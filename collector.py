"""Opt-in, public USD-M BTC/ETH data prototype. No trading or private endpoints."""
import datetime as dt
import json
import logging
import os
from pathlib import Path
import queue
import random
import signal
import threading
import time
import urllib.error
import urllib.request
import uuid
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import websocket
from collector_core import BookGap, LocalBook, Minutes, json_default

BASE = "https://fapi.binance.com"
BLOCKED = {403, 418, 429, 451}
SYMBOLS = {"BTCUSDT": "1", "ETHUSDT": "0.1"}  # quote-price bins, not exchange tick footprints
STOP = threading.Event()
LOCK = threading.Lock()
STATE = {"halt_reason": None, "symbols": {}, "started_ms": int(time.time()*1000)}
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

def ms():
    return time.time_ns() // 1_000_000

def update(symbol, **values):
    with LOCK:
        STATE["symbols"].setdefault(symbol, {}).update(values)

def halt(reason):
    if reason.startswith("access_or_rate_limit_"):
        try:
            marker = Path(os.environ.get("DATA_DIR", "/data")) / "ACCESS_HALT.txt"
            marker.write_text(reason + "\n", encoding="utf-8")
        except OSError:
            logging.exception("cannot persist access halt marker")
    with LOCK:
        if not STATE["halt_reason"]:
            STATE["halt_reason"] = reason
    logging.error("collector halted: %s", reason)
    STOP.set()

def restriction(exc):
    code = getattr(exc, "status_code", None) or getattr(exc, "code", None)
    if code in BLOCKED:
        halt("access_or_rate_limit_" + str(code))
        return True
    return False

def get_json(path):
    req = urllib.request.Request(BASE + path, headers={"User-Agent": "openbot-public-collector/0.1"})
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            return json.load(response)
    except Exception as exc:
        restriction(exc)
        raise

def connect(url):
    try:
        return websocket.create_connection(url, timeout=15, enable_multithread=True)
    except Exception as exc:
        restriction(exc)
        raise

class Journal:
    """Single-process bounded JSONL journal. Mount a persistent writable volume for retention."""
    def __init__(self, directory, max_bytes=256*1024*1024, segment_bytes=8*1024*1024):
        self.root = Path(directory)
        self.root.mkdir(parents=True, exist_ok=True)
        self.max_bytes, self.segment_bytes = max_bytes, segment_bytes
        self.lock = threading.Lock()
        self.boot = uuid.uuid4().hex
        self.part = 0
        self.path = None
        self.size = 0

    def append(self, record):
        try:
            self._append(record)
        except Exception:
            halt("journal_write_failed")
            raise

    def _append(self, record):
        line = (json.dumps(record, default=json_default, separators=(",", ":"), allow_nan=False) + "\n").encode()
        if len(line) > self.segment_bytes:
            raise ValueError("record exceeds segment size")
        with self.lock:
            day = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")
            if (self.path is None or not self.path.name.startswith("openbot-" + day + "-")
                    or self.size + len(line) > self.segment_bytes):
                self.part += 1
                self.path = self.root / f"openbot-{day}-{self.boot}-{self.part:08d}.jsonl"
                self.size = 0
            with self.path.open("ab") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
            self.size += len(line)
            files = sorted(self.root.glob("openbot-????????-????????????????????????????????-????????.jsonl"),
                           key=lambda p: p.stat().st_mtime_ns)
            total = sum(p.stat().st_size for p in files)
            for p in files:
                if total <= self.max_bytes:
                    break
                if p == self.path:
                    continue
                n = p.stat().st_size
                p.unlink()
                total -= n

def pause(delay):
    STOP.wait(delay + random.uniform(0, min(2, delay/4)))

def trade_worker(symbol, journal):
    delay = 1
    minutes = Minutes(symbol, SYMBOLS[symbol], journal.append)
    url = f"wss://fstream.binance.com/market/ws/{symbol.lower()}@aggTrade"
    try:
        while not STOP.is_set():
            ws = None
            try:
                ws = connect(url)
                update(symbol, trade="connected")
                last_status = 0
                while not STOP.is_set():
                    msg = json.loads(ws.recv())
                    if msg.get("e") != "aggTrade" or msg.get("s") != symbol:
                        raise ValueError("unexpected trade event")
                    minutes.trade(msg, ms())
                    now = ms()
                    if now - last_status >= 1000:
                        update(symbol, last_trade_ms=now, trade="connected")
                        last_status = now
                    delay = 1
            except Exception as exc:
                restriction(exc)
                minutes.gap()
                update(symbol, trade="disconnected", trade_error=type(exc).__name__)
            finally:
                if ws:
                    ws.close()
            if not STOP.is_set():
                pause(delay)
                delay = min(delay*2, 60)
    finally:
        minutes.gap()
        if minutes.current:
            try:
                minutes.finish()
            except Exception:
                halt("journal_write_failed")

def depth_walk(levels, notional, descending):
    remaining, base, quote = Decimal(str(notional)), Decimal(0), Decimal(0)
    for price in sorted(levels, reverse=descending):
        take = min(levels[price], remaining / price)
        base += take
        quote += take * price
        remaining -= take * price
        if remaining <= Decimal("0.00000001"):
            break
    return {"filled_quote": str(quote), "base": str(base), "complete": remaining <= Decimal("0.00000001"),
            "vwap": str(quote/base) if base else None}

def depth_worker(symbol, journal):
    delay = 1
    url = f"wss://fstream.binance.com/public/ws/{symbol.lower()}@depth"
    while not STOP.is_set():
        ws = None
        done = threading.Event()
        inbox = queue.Queue(maxsize=4096)
        error = []
        reader = None
        try:
            ws = connect(url)
            def receive():
                try:
                    while not done.is_set() and not STOP.is_set():
                        raw = json.loads(ws.recv())
                        if raw.get("e") != "depthUpdate" or raw.get("s") != symbol:
                            raise BookGap("unexpected depth event")
                        inbox.put_nowait((raw, ms()))
                except Exception as exc:
                    error.append(exc)
                    done.set()
            reader = threading.Thread(target=receive, daemon=True)
            reader.start()
            snapshot = get_json(f"/fapi/v1/depth?symbol={symbol}&limit=1000")
            book = LocalBook()
            book.snapshot(snapshot)
            last_sample = None
            while not STOP.is_set() and not done.is_set():
                try:
                    event, received = inbox.get(timeout=2)
                except queue.Empty:
                    continue
                if ms() - received > 5000:
                    raise BookGap("depth backlog stale")
                applied = book.apply(event)
                if not applied:
                    continue
                if len(book.bids) + len(book.asks) > 20000:
                    raise BookGap("book capacity exceeded")
                now = ms()
                if last_sample is None or now - last_sample >= 60000:
                    sample = book.sample(int(event["E"]), received)
                    if sample:
                        sample.update(schema="openbot-depth-sample-v1", symbol=symbol, sampled_ms=now,
                                      buy_depth=depth_walk(book.asks, 10000, False),
                                      sell_depth=depth_walk(book.bids, 10000, True),
                                      buy_depth_100k=depth_walk(book.asks, 100000, False),
                                      sell_depth_100k=depth_walk(book.bids, 100000, True))
                        journal.append(sample)
                        last_sample = now
                update(symbol, book="sequence_synced", last_depth_ms=received)
                delay = 1
            if error:
                raise error[0]
        except OSError as exc:
            restriction(exc)
            update(symbol, book="unavailable", depth_error=type(exc).__name__)
        except Exception as exc:
            restriction(exc)
            update(symbol, book="unavailable", depth_error=type(exc).__name__)
        finally:
            done.set()
            if ws:
                ws.close()
            if reader:
                reader.join(timeout=2)
            update(symbol, book="unavailable")
        if not STOP.is_set():
            pause(delay)
            delay = min(delay*2, 60)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ("/health", "/status"):
            self.send_error(404)
            return
        with LOCK:
            report = json.loads(json.dumps(STATE))
        now = ms()
        for item in report["symbols"].values():
            item["trade_fresh"] = item.get("trade") == "connected" and 0 <= now - item.get("last_trade_ms", 0) <= 15000
            item["book_fresh"] = item.get("book") == "sequence_synced" and 0 <= now - item.get("last_depth_ms", 0) <= 15000
        body = json.dumps(report).encode()
        self.send_response(503 if STOP.is_set() else 200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

def main():
    if os.environ.get("ENABLE_COLLECTOR") != "1":
        raise SystemExit("Set ENABLE_COLLECTOR=1 to authorize public data collection.")
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    if (data_dir / "ACCESS_HALT.txt").exists():
        raise SystemExit("Access halt marker present. Review exchange restrictions before any restart.")
    journal = Journal(data_dir)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: STOP.set())
    workers = []
    for symbol in SYMBOLS:
        for target in (trade_worker, depth_worker):
            t = threading.Thread(target=target, args=(symbol, journal), daemon=True)
            t.start()
            workers.append(t)
    server = ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler)
    server.timeout = 1
    try:
        while not STOP.is_set():
            if any(not t.is_alive() for t in workers):
                halt("worker_exited")
                break
            server.handle_request()
    finally:
        STOP.set()
        server.server_close()
        for t in workers:
            t.join(timeout=18)
    if STATE["halt_reason"]:
        raise SystemExit(1)

if __name__ == "__main__":
    main()
