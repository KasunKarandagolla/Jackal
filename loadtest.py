"""Bounded public USD-M aggregate-trade capacity qualification. Not a production feed."""
import collections
import datetime as dt
import gzip
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import random
import re
import resource
import shutil
import signal
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from decimal import Decimal

BASE = "https://fapi.binance.com"
WS = "wss://fstream.binance.com/market/stream"
MIB = 1024 * 1024
BLOCKED = {403, 418, 429, 451}
STOP = threading.Event()
BOOT = uuid.uuid4().hex
LOG = logging.getLogger("capacity")
MINUTE = 60000
LAG_BOUNDS = (100, 250, 500, 1000, 2000, 5000, 10000, 30000)
STATE = {"schema": "openbot-capacity-v1", "boot_id": BOOT, "phase": "idle", "production_routable": False}
LOCK = threading.Lock()


def now_ms():
    return time.time_ns() // 1_000_000


def config_time(value):
    stamp = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None or stamp.utcoffset() != dt.timedelta(0):
        raise ValueError("timestamps must include UTC offset")
    return int(stamp.timestamp() * 1000)


def scale_for(value):
    d = Decimal(value)
    if not d.is_finite() or d <= 0:
        raise ValueError("invalid exchange precision")
    return max(0, -d.normalize().as_tuple().exponent)


def units(value, scale):
    """Exact integer decimal conversion; refuse precision loss."""
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError("invalid decimal")
    whole, dot, frac = value.partition(".")
    if not whole.isascii() or not whole.isdigit() or (dot and (not frac.isascii() or not frac.isdigit())):
        raise ValueError("invalid decimal")
    if len(frac) > scale:
        if any(c != "0" for c in frac[scale:]):
            raise ValueError("precision exceeds manifest")
        frac = frac[:scale]
    return int(whole) * 10**scale + int(frac.ljust(scale, "0") or "0")


def discover(info):
    result = {}
    for s in info["symbols"]:
        if (s["status"], s["contractType"], s["quoteAsset"], s["marginAsset"]) != ("TRADING", "PERPETUAL", "USDT", "USDT"):
            continue
        name = s["symbol"]
        if not isinstance(name, str) or not 1 <= len(name) <= 64 or any(not c.isalnum() and c not in "_-" for c in name):
            raise ValueError("unsupported symbol")
        filters = {x["filterType"]: x for x in s["filters"]}
        tick = filters["PRICE_FILTER"]["tickSize"]
        step = filters["LOT_SIZE"]["stepSize"]
        ps, qs = scale_for(tick), max(scale_for(step), int(s["quantityPrecision"]))
        if not 0 <= ps <= 16 or not 0 <= qs <= 16:
            raise ValueError("unsupported precision")
        if name in result:
            raise ValueError("duplicate symbol")
        result[name] = (ps, qs, units(tick, ps))
    if not result:
        raise ValueError("empty universe")
    return result


def partition(spec, shard, count):
    if count != 2 or shard not in (0, 1):
        raise ValueError("exactly two shards")
    # Stable even when one collector restarts with a changed exchange universe.
    # Compare manifest digests to establish the same snapshot across services.
    return {k: v for k, v in sorted(spec.items()) if int.from_bytes(hashlib.sha256(k.encode()).digest()[:8], "big") % count == shard}


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def publish(**data):
    with LOCK:
        STATE.update(data)


def log_status():
    with LOCK:
        data = {k: v for k, v in STATE.items() if k not in {"symbols", "sample"}}
    LOG.info("%s", json.dumps(data, separators=(",", ":")))


def read_cgroup():
    for base in (Path("/sys/fs/cgroup"), Path("/sys/fs/cgroup/memory")):
        for name in ("memory.current", "memory.usage_in_bytes"):
            try:
                return int((base / name).read_text().strip())
            except (OSError, ValueError):
                continue
    return None


def throttle():
    try:
        p = Path("/sys/fs/cgroup/cpu.stat")
        return dict((k, int(v)) for k, v in (line.split() for line in p.read_text().splitlines()))
    except (OSError, ValueError):
        return {}


class CapacityExceeded(RuntimeError):
    pass


class Accumulator:
    """One shard, one event processing thread, exact integer tick/quantity bins."""
    def __init__(self, spec, per_symbol_cap=5000, global_cap=100000, grace_ms=5000):
        self.spec = spec
        self.per_symbol_cap = per_symbol_cap
        self.global_cap = global_cap
        self.grace_ms = grace_ms
        self.active = {}
        self.last = {}
        self.last_seen = {}
        self.metrics = collections.Counter()
        self.lag = [0] * (len(LAG_BOUNDS) + 1)
        self.peak_lag = 0
        self.bins = 0
        self.peak_bins = 0
        self.sealed_before = 0
        self.epoch = 0
        self.symbol_epoch = {}
        self.symbol_gaps = collections.Counter()
        self.connection_ready_ms = None

    def disconnect(self):
        self.epoch += 1
        self.connection_ready_ms = None
        for row in self.active.values():
            row["partial"] = True

    def connected(self, stamp):
        self.connection_ready_ms = stamp

    def trade(self, msg, recv_ms):
        name = msg["s"]
        if name not in self.spec or msg.get("e") != "aggTrade" or msg.get("st", 1) != 1:
            raise ValueError("unexpected symbol or market")
        if type(msg["m"]) is not bool or type(msg["a"]) is not int or type(msg["T"]) is not int:
            raise ValueError("invalid trade metadata")
        aid, ts = msg["a"], msg["T"]
        if aid < 0 or ts <= 0 or ts > recv_ms + 5000:
            raise ValueError("invalid event clock or ID")
        old = self.last.get(name)
        if old is not None and aid <= old:
            self.metrics["duplicate_or_out_of_order"] += 1
            if aid < old:
                self.metrics["out_of_order"] += 1
                self.symbol_gaps[name] += 1
                for key, row in self.active.items():
                    if key[0] == name:
                        row["partial"] = True
            return
        gap = old is not None and aid != old + 1
        if gap:
            self.metrics["gap_events"] += 1
            self.metrics["missing_id_count"] += aid - old - 1
            self.symbol_gaps[name] += 1
            for key, row in self.active.items():
                if key[0] == name:
                    row["partial"] = True
        self.last[name] = aid
        self.last_seen[name] = recv_ms
        self.metrics["accepted_ids"] += 1
        minute = ts // MINUTE * MINUTE
        if minute < self.sealed_before:
            self.metrics["late_after_seal"] += 1
            self.symbol_gaps[name] += 1
            return
        ps, qs, tick = self.spec[name]
        p, q = units(msg["p"], ps), units(msg["q"], qs)
        if p <= 0 or q <= 0 or p % tick:
            raise ValueError("nonpositive or off-tick trade")
        key = (name, minute)
        first_in_epoch = self.symbol_epoch.get(name) != self.epoch
        row = self.active.get(key)
        if row is None:
            row = dict(symbol=name, minute_ms=minute, price_scale=ps, qty_scale=qs,
                       tick_units=tick, open=p, high=p, low=p, close=p,
                       open_ms=ts, close_ms=ts, buy=0, sell=0, quote=0, count=0,
                       first_id=aid, last_id=aid, levels={}, partial=bool(
                           first_in_epoch or gap or self.connection_ready_ms is None
                           or minute < self.connection_ready_ms))
            self.active[key] = row
        self.symbol_epoch[name] = self.epoch
        if gap:
            row["partial"] = True
        if ts < row["open_ms"]:
            row["open"], row["open_ms"] = p, ts
        if ts >= row["close_ms"]:
            row["close"], row["close_ms"] = p, ts
        row["high"], row["low"] = max(row["high"], p), min(row["low"], p)
        levels = row["levels"]
        if p not in levels:
            if len(levels) >= self.per_symbol_cap or self.bins >= self.global_cap:
                row["partial"] = True
                self.metrics["capacity_exceeded"] += 1
                raise CapacityExceeded("price-level capacity exceeded")
            levels[p] = [0, 0, 0]
            self.bins += 1
            self.peak_bins = max(self.peak_bins, self.bins)
        side = 1 if msg["m"] else 0
        levels[p][side] += q
        levels[p][2] += 1
        row["sell" if side else "buy"] += q
        row["quote"] += p*q
        row["count"] += 1
        row["last_id"] = aid
        self.metrics["processed"] += 1
        lag = max(0, recv_ms - ts)
        self.peak_lag = max(self.peak_lag, lag)
        i = 0
        while i < len(LAG_BOUNDS) and lag > LAG_BOUNDS[i]:
            i += 1
        self.lag[i] += 1

    def seal(self, stamp, finish=False):
        boundary = (stamp - self.grace_ms) // MINUTE * MINUTE
        self.sealed_before = max(self.sealed_before, boundary)
        groups = collections.defaultdict(list)
        for key in list(self.active):
            if key[1] >= boundary and not finish:
                continue
            row = self.active.pop(key)
            if finish and key[1] >= boundary:
                row["partial"] = True
            levels = row.pop("levels")
            self.bins -= len(levels)
            row["levels"] = [[p, *v] for p, v in sorted(levels.items())]
            row["quality"] = "partial" if row.pop("partial") else "observed_contiguous"
            self.metrics["sealed_" + row["quality"]] += 1
            groups[key[1]].append(row)
        return sorted(groups.items())

    def p95_ms(self):
        total = sum(self.lag)
        if not total:
            return None
        n = 0
        for i, count in enumerate(self.lag):
            n += count
            if n * 100 >= total * 95:
                return LAG_BOUNDS[i] if i < len(LAG_BOUNDS) else ">30000"

    def symbol_status(self, stamp):
        return {k: {"observed": k in self.last, "last_id": self.last.get(k),
                    "idle_ms": stamp-self.last_seen[k] if k in self.last_seen else None,
                    "gap_events": self.symbol_gaps[k]} for k in self.spec}


class Journal:
    """Closed minute segments, exact price/size integers, capped ephemeral storage."""
    def __init__(self, root, cap=600*MIB, max_age_ms=86400000, free_floor=150*MIB, boot=BOOT):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.cap, self.max_age_ms, self.free_floor, self.boot = cap, max_age_ms, free_floor, boot
        self.written = 0
        self.evicted = 0
        self.evicted_bytes = 0
        self.last_sample = []
        self.total = 0
        self.peak_segment = 0
        self.max_write_ms = 0

    def files(self):
        return sorted((p for p in self.root.glob("minute-*.jsonl.gz") if re.fullmatch(
            r"minute-\d{13}-[a-f0-9]{32}-\d{6}\.jsonl\.gz", p.name)), key=lambda p: p.name)

    def trim(self, stamp, incoming=0):
        files = self.files()
        sizes = [(p, p.stat().st_size) for p in files]
        self.total = sum(s for _, s in sizes)
        for p, n in sizes:
            expired = int(p.name.split("-")[1]) < stamp - self.max_age_ms
            low_disk = shutil.disk_usage(self.root).free < self.free_floor + incoming
            if not expired and self.total + incoming <= self.cap and not low_disk:
                continue
            p.unlink()
            self.total -= n
            self.evicted += 1
            self.evicted_bytes += n
        if self.total + incoming > self.cap or shutil.disk_usage(self.root).free < self.free_floor + incoming:
            raise CapacityExceeded("storage headroom unavailable")

    def write(self, minute, rows, stamp):
        try:
            return self._write(minute, rows, stamp)
        except OSError as exc:
            raise CapacityExceeded("journal I/O failure") from exc

    def _write(self, minute, rows, stamp):
        start = time.monotonic()
        # Reserve 16 MiB for temporary compressed file before writing.
        reserve = 16*MIB
        self.trim(stamp, min(reserve, self.cap))
        self.written += 1
        path = self.root / f"minute-{minute:013d}-{self.boot}-{self.written:06d}.jsonl.gz"
        temp = path.with_suffix(".tmp")
        try:
            with temp.open("xb") as raw:
                with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=1, mtime=0) as out:
                    for row in rows:
                        out.write((json.dumps(row, separators=(",", ":"))+"\n").encode())
                raw.flush()
                os.fsync(raw.fileno())
            size = temp.stat().st_size
            if size > min(reserve, self.cap):
                raise CapacityExceeded("compressed segment exceeded reservation")
            self.trim(stamp, size)
            os.replace(temp, path)
            self.total += size
            self.peak_segment = max(self.peak_segment, size)
            self.max_write_ms = max(self.max_write_ms, int((time.monotonic()-start)*1000))
            # Small, read-only summary. Full segments remain in /data.
            sample = sorted(rows, key=lambda r: (r["symbol"] not in {"BTCUSDT", "ETHUSDT"}, -r["count"], r["symbol"]))[:8]
            self.last_sample = [{k: v for k, v in row.items() if k != "levels"} for row in sample]
        finally:
            temp.unlink(missing_ok=True)


def access_status(exc):
    return getattr(exc, "status_code", None) or getattr(exc, "code", None)


def run(start_ms, end_ms, shard):
    import websocket
    if now_ms() >= end_ms:
        publish(phase="expired")
        return
    while not STOP.is_set() and now_ms() < start_ms:
        STOP.wait(min(1, (start_ms-now_ms())/1000) if start_ms > now_ms() else 0)
    if STOP.is_set() or now_ms() >= end_ms:
        publish(phase="expired")
        return
    req = urllib.request.Request(BASE+"/fapi/v1/exchangeInfo", headers={"User-Agent":"openbot-capacity/1.0"})
    with urllib.request.urlopen(req, timeout=15) as response:
        info = json.load(response)
    universe = discover(info)
    spec = partition(universe, shard, 2)
    if not spec:
        raise ValueError("empty shard")
    limit = int(os.environ.get("SYMBOL_LIMIT", "0"))
    if limit < 0:
        raise ValueError("SYMBOL_LIMIT must be nonnegative")
    if limit:
        spec = dict(list(spec.items())[:limit])
    acc = Accumulator(spec)
    journal = Journal(Path(os.environ.get("DATA_DIR", "/data")) / "qualification")
    publish(phase="connecting", universe_count=len(universe), universe_sha256=digest(universe),
            assigned_count=len(spec), shard_sha256=digest(spec), shard=shard,
            start_ms=start_ms, end_ms=end_ms, symbols=acc.symbol_status(now_ms()),
            coverage_limit=limit, stream="aggTrade", data_quality="not_reconciled")
    stream_names = [s.lower()+"@aggTrade" for s in spec]
    delay = 1
    previous_cpu, previous_wall = time.process_time(), time.monotonic()
    last_report = 0
    peak_mem, peak_cpu = 0, 0
    last_timing = now_ms()
    ws = None
    reason = None
    try:
        while not STOP.is_set() and now_ms() < end_ms:
            try:
                ws = websocket.create_connection(WS, timeout=10)
                ws.send(json.dumps({"method":"SUBSCRIBE","params":stream_names,"id":1}))
                ws.settimeout(1.0)
                acknowledged = False
                subscribe_deadline = time.monotonic()+15
                connected_at = time.monotonic()
                last_frame_at = connected_at
                while not STOP.is_set() and now_ms() < end_ms:
                    try:
                        frame = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        frame = None
                    stamp = now_ms()
                    if frame == "":
                        raise ConnectionError("websocket closed")
                    if frame is not None:
                        last_frame_at = time.monotonic()
                        if len(frame) > MIB:
                            raise CapacityExceeded("oversized websocket frame")
                        msg = json.loads(frame)
                        if "id" in msg and msg["id"] == 1:
                            if msg.get("result", "missing") is not None:
                                raise ValueError("subscription rejected")
                            acknowledged = True
                            acc.connected(stamp)
                            publish(phase="running")
                            delay = 1
                        else:
                            if not acknowledged:
                                # Before subscription acknowledgement no coverage claim.
                                acc.metrics["pre_ack_frames"] += 1
                            else:
                                acc.trade(msg.get("data", msg), stamp)
                    if acknowledged and len(spec) >= 20 and time.monotonic()-last_frame_at > 30:
                        raise TimeoutError("shard stream silent")
                    if not acknowledged and time.monotonic() > subscribe_deadline:
                        raise TimeoutError("subscription acknowledgement timeout")
                    if stamp-last_timing >= 1000:
                        for minute, rows in acc.seal(stamp):
                            journal.write(minute, rows, stamp)
                        last_timing = stamp
                    if stamp-last_report >= 10000:
                        wall, cpu = time.monotonic(), time.process_time()
                        cpu_pct = round((cpu-previous_cpu)/max(wall-previous_wall, .001)*1000, 2)
                        previous_cpu, previous_wall = cpu, wall
                        mem = read_cgroup()
                        peak_cpu = max(peak_cpu, cpu_pct)
                        peak_mem = max(peak_mem, mem or 0)
                        publish(phase="running" if acknowledged else "connecting", observed_symbols=len(acc.last),
                                events=dict(acc.metrics), latency_p95_upper_ms=acc.p95_ms(),
                                peak_latency_ms=acc.peak_lag, active_bins=acc.bins, peak_bins=acc.peak_bins,
                                cpu_pct_of_0_1_vcpu=cpu_pct, peak_sample_cpu_pct=peak_cpu, memory_cgroup_bytes=mem,
                                peak_sample_memory_bytes=peak_mem,
                                max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                                cgroup_cpu=throttle(), storage_bytes=journal.total, segments_written=journal.written,
                                segments_evicted=journal.evicted, bytes_evicted=journal.evicted_bytes,
                                peak_segment_bytes=journal.peak_segment, max_write_ms=journal.max_write_ms,
                                sample=journal.last_sample, symbols=acc.symbol_status(stamp), reported_ms=stamp)
                        last_report = stamp
                        log_status()
                        if mem is not None and mem >= 210*MIB:
                            raise CapacityExceeded("memory safety ceiling")
                    if time.monotonic()-connected_at >= 23.5*3600:
                        raise ConnectionError("scheduled connection renewal")
            except (CapacityExceeded, ValueError, OSError) as exc:
                # Disk, data schema and access errors must not be mistaken for transient socket failures.
                if isinstance(exc, (CapacityExceeded, ValueError)) or access_status(exc) in BLOCKED:
                    raise
                if isinstance(exc, OSError) and not isinstance(exc, (ConnectionError, TimeoutError)) and exc.errno in (13, 28, 5, 30):
                    raise
                acc.metrics["reconnects"] += 1
                acc.disconnect()
                publish(phase="reconnecting", last_error=type(exc).__name__)
            except websocket.WebSocketException as exc:
                if access_status(exc) in BLOCKED:
                    raise
                acc.metrics["reconnects"] += 1
                acc.disconnect()
                publish(phase="reconnecting", last_error=type(exc).__name__)
            finally:
                if ws is not None:
                    ws.close(timeout=1)
                    ws = None
            if not STOP.is_set() and now_ms() < end_ms:
                STOP.wait(min(delay+random.random(), max(0, (end_ms-now_ms())/1000)))
                delay = min(delay*2, 60)
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}" if access_status(exc) not in BLOCKED else f"access_or_rate_limit_{access_status(exc)}"
        LOG.error("collection halted: %s", reason)
    finally:
        acc.disconnect()
        try:
            for minute, rows in acc.seal(now_ms(), finish=True):
                journal.write(minute, rows, now_ms())
        except Exception as exc:
            reason = reason or "final flush: "+type(exc).__name__
        publish(phase="halted" if reason else "finished", halt_reason=reason,
                events=dict(acc.metrics), observed_symbols=len(acc.last), symbols=acc.symbol_status(now_ms()),
                sample=journal.last_sample, storage_bytes=journal.total, segments_written=journal.written,
                latency_p95_upper_ms=acc.p95_ms(), peak_latency_ms=acc.peak_lag,
                peak_bins=acc.peak_bins, peak_sample_cpu_pct=peak_cpu, peak_sample_memory_bytes=peak_mem,
                peak_segment_bytes=journal.peak_segment, max_write_ms=journal.max_write_ms,
                segments_evicted=journal.evicted, bytes_evicted=journal.evicted_bytes, finished_ms=now_ms())
        log_status()


class BoundedHTTPServer(HTTPServer):
    def get_request(self):
        conn, addr = super().get_request()
        conn.settimeout(3)
        return conn, addr


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            body = b'{"process":"alive","production_routable":false}'
        elif self.path == "/status":
            token = os.environ.get("STATUS_TOKEN", "")
            if not token or not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer "+token):
                self.send_error(403)
                return
            with LOCK:
                body = json.dumps(STATE, separators=(",", ":")).encode()
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def worker():
    try:
        start = config_time(os.environ["TEST_START_UTC"])
        end = config_time(os.environ["TEST_END_UTC"])
        if not 0 < end-start <= 86400000:
            raise ValueError("initial test interval must be at most 24h")
        shard = int(os.environ["SHARD"])
        if shard not in (0, 1):
            raise ValueError("SHARD must be 0 or 1")
        if not os.environ.get("STATUS_TOKEN"):
            raise ValueError("STATUS_TOKEN required")
        publish(phase="waiting", start_ms=start, end_ms=end, shard=shard)
        run(start, end, shard)
    except Exception as exc:
        publish(phase="halted", halt_reason=(f"access_or_rate_limit_{access_status(exc)}"
                if access_status(exc) in BLOCKED else type(exc).__name__))
        log_status()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # No API calls without explicit opt-in. Container remains alive after deadline/failure
    # so Northflank does not restart it solely because the qualification ended.
    signal.signal(signal.SIGTERM, lambda *_: STOP.set())
    signal.signal(signal.SIGINT, lambda *_: STOP.set())
    server = BoundedHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler)
    server.socket.settimeout(1)
    server.timeout = 1
    t = None
    if os.environ.get("ENABLE_LOAD_TEST") == "1":
        t = threading.Thread(target=worker, daemon=True)
        t.start()
    else:
        log_status()
    try:
        while not STOP.is_set():
            server.handle_request()
    finally:
        STOP.set()
        server.server_close()
        if t:
            t.join(timeout=20)


if __name__ == "__main__":
    main()
