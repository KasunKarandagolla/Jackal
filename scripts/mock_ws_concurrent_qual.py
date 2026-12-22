"""Live mock-Binance REST + WebSocket concurrency qualification runner for Hosted Collector V4.

Launches real `jackal-collector` Linux binaries inside `--cpus=0.1 --memory=256m --memory-swap=256m`
ext4-backed Docker containers streaming the real captured 517-symbol universe (260/257 shard split)
while concurrently polling `/health`, `/v4/status`, `/v4/pull`, and simulating a slow-dripping client.

Architecture note for Docker Desktop WSL2:
- Each trial launches a dedicated Python sidecar container (`--sidecar`) on an isolated Docker
  network (no internet access).
- `jackal-collector` joins `--network container:<sidecar>` so `127.0.0.1` is shared (keeping
  `ALLOW_LOOPBACK_MOCK_FEED=1` strictly loopback-only!), while `jackal-collector` retains its OWN
  separate `--cpus=0.1 --memory=256m --memory-swap=256m` cgroup and ext4 `/data` bind mount.
"""
import base64
import hashlib
import http.server
import json
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

SIDECAR_IMAGE = os.environ.get(
    "MOCK_SIDECAR_IMAGE",
    "freqtradeorg/freqtrade@sha256:0cc4b6dc9b16e0516d27efae1765e925da7d6aea5c8f3c3825930ffe3098d7c7",
)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def build_ws_accept(key: str) -> str:
    magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    return base64.b64encode(hashlib.sha1((key + magic).encode()).digest()).decode()


def ws_send_text(sock: socket.socket, text: str) -> None:
    payload = text.encode("utf-8")
    n = len(payload)
    if n < 126:
        hdr = bytes([0x81, n])
    elif n < 65536:
        hdr = struct.pack("!BBH", 0x81, 126, n)
    else:
        hdr = struct.pack("!BBQ", 0x81, 127, n)
    sock.sendall(hdr + payload)


def ws_recv_frame(sock: socket.socket) -> str:
    def exact(k):
        buf = bytearray()
        while len(buf) < k:
            chunk = sock.recv(k - len(buf))
            if not chunk:
                raise EOFError("closed")
            buf.extend(chunk)
        return bytes(buf)

    b1, b2 = exact(2)
    masked = (b2 & 0x80) != 0
    n = b2 & 0x7F
    if n == 126:
        n = struct.unpack("!H", exact(2))[0]
    elif n == 127:
        n = struct.unpack("!Q", exact(8))[0]
    mask = exact(4) if masked else b""
    data = bytearray(exact(n))
    if masked:
        for i in range(n):
            data[i] ^= mask[i % 4]
    return data.decode("utf-8")


def parse_shard_symbols(exchange_info_path: Path, shard: int) -> list:
    info = json.loads(exchange_info_path.read_text(encoding="utf-8"))

    def sig_dec(v: str) -> int:
        return len(v.split(".")[1].rstrip("0")) if "." in v else 0

    out = []
    for s in info["symbols"]:
        sh = hashlib.sha256(s["symbol"].encode("utf-8")).digest()[7] & 1
        if sh != shard:
            continue
        pf = next(f for f in s["filters"] if f["filterType"] == "PRICE_FILTER")
        ps = max(sig_dec(pf["tickSize"]), s["pricePrecision"])
        tick_units = int(round(float(pf["tickSize"]) * (10 ** ps)))
        out.append((s["symbol"], ps, max(1, tick_units)))
    return out


def sidecar_main() -> None:
    """Runs inside the isolated sidecar container: serves REST + WS mock feed on 127.0.0.1,
    and after collector starts in the same netns, runs concurrent /health, /v4/status, /v4/pull,
    and slow-client probes, writing probe results to the mounted JSON output file."""
    exchange_info_path = Path(sys.argv[2])
    shard = int(sys.argv[3])
    target_eps = int(sys.argv[4])
    duration_s = int(sys.argv[5])
    rest_port = int(sys.argv[6])
    ws_port = int(sys.argv[7])
    api_port = int(sys.argv[8])
    data_tok = sys.argv[9]
    out_json = Path(sys.argv[10])

    raw_exchange_info = exchange_info_path.read_bytes()
    symbols_meta = parse_shard_symbols(exchange_info_path, shard)
    stop_evt = threading.Event()
    ws_sent = {"count": 0, "bytes": 0, "error": None}

    class RestHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw_exchange_info)))
            self.end_headers()
            self.wfile.write(raw_exchange_info)

        def log_message(self, *a):
            pass

    rest_srv = http.server.ThreadingHTTPServer(("127.0.0.1", rest_port), RestHandler)
    threading.Thread(target=rest_srv.serve_forever, daemon=True).start()

    ws_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    ws_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ws_srv.bind(("127.0.0.1", ws_port))
    ws_srv.listen(4)
    ws_srv.settimeout(1.0)

    def ws_loop():
        try:
            conn = None
            while not stop_evt.is_set():
                try:
                    conn, _ = ws_srv.accept()
                    break
                except socket.timeout:
                    continue
            if conn is None:
                ws_sent["error"] = "no_ws_connection"
                return
            conn.settimeout(10.0)
            req = b""
            while b"\r\n\r\n" not in req:
                c = conn.recv(4096)
                if not c:
                    ws_sent["error"] = "empty_ws_handshake"
                    return
                req += c
            key = ""
            for line in req.decode("ascii", "ignore").split("\r\n"):
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            accept = build_ws_accept(key)
            resp = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            conn.sendall(resp.encode("ascii"))
            sub = json.loads(ws_recv_frame(conn))
            sub_id = sub.get("id", 1)
            ws_send_text(conn, json.dumps({"id": sub_id, "result": None}))

            rng = random.Random(1000 + shard * 31 + target_eps)
            ids = [1] * len(symbols_meta)
            t0 = time.monotonic()
            next_due = t0
            interval = 1.0 / max(1, target_eps)
            batch_idx = 0
            while not stop_evt.is_set() and (time.monotonic() - t0) < duration_s:
                now_ms = int(time.time() * 1000)
                idx = rng.randrange(10) if rng.randrange(10) < 4 else rng.randrange(len(symbols_meta))
                sym, ps, tick = symbols_meta[idx]
                base = 10000 + rng.randrange(40)
                if sym in ("AGTUSDT", "BRUSDT", "QUSDT", "\u5e01\u5b89\u4eba\u751fUSDT") and rng.randrange(20) == 0:
                    price = f"{base / (10 ** ps):.{ps}f}"
                else:
                    price = f"{(base * tick) / (10 ** ps):.{ps}f}"
                msg = json.dumps(
                    {
                        "stream": f"{sym.lower()}@aggTrade",
                        "data": {
                            "e": "aggTrade",
                            "s": sym,
                            "a": ids[idx],
                            "T": max(1, now_ms - 5),
                            "p": price,
                            "q": "1.25",
                            "m": (batch_idx % 2 == 1),
                            "st": 1,
                        },
                    },
                    separators=(",", ":"),
                )
                ids[idx] += 1
                ws_send_text(conn, msg)
                ws_sent["count"] += 1
                ws_sent["bytes"] += len(msg)
                batch_idx += 1
                next_due += interval
                if batch_idx % 16 == 0:
                    rem = next_due - time.monotonic()
                    if rem > 0.001:
                        time.sleep(min(rem, 0.05))
            try:
                conn.sendall(bytes([0x88, 0x00]))
                conn.close()
            except OSError:
                pass
        except Exception as e:
            ws_sent["error"] = str(e)

    ws_thread = threading.Thread(target=ws_loop, daemon=True)
    ws_thread.start()

    # Wait for collector /health ready
    ready = False
    for _ in range(100):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{api_port}/health", timeout=2).read()
            ready = True
            break
        except Exception:
            time.sleep(0.2)

    health_latencies_ms = []
    status_samples = []
    pull_bytes = 0
    pull_ok = 0
    pull_errors = 0
    slow_client_health_ms = []
    t_begin = time.monotonic()

    def poll_loop():
        nonlocal pull_bytes, pull_ok, pull_errors
        while (time.monotonic() - t_begin) < duration_s and not stop_evt.is_set():
            h0 = time.perf_counter()
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{api_port}/health", timeout=3).read()
                health_latencies_ms.append(round((time.perf_counter() - h0) * 1000, 2))
            except Exception:
                health_latencies_ms.append(-1.0)

            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{api_port}/v4/status",
                    headers={"Authorization": f"Bearer {data_tok}"},
                )
                st = json.loads(urllib.request.urlopen(req, timeout=5).read())
                status_samples.append(
                    {
                        "t_s": round(time.monotonic() - t_begin, 1),
                        "phase": st.get("phase"),
                        "processed": (st.get("events") or {}).get("processed"),
                        "lag_p95_ms": st.get("latency_p95_upper_ms"),
                        "mem_bytes": st.get("memory_bytes"),
                        "host_state": st.get("host_state"),
                    }
                )
            except Exception:
                pass
            time.sleep(0.35)
            try:
                now_ms = int(time.time() * 1000)
                body = json.dumps(
                    {
                        "schema_version": 1,
                        "shard": shard,
                        "request_id": f"q-{int(time.monotonic() * 1000)}",
                        "max_payload_bytes": 2097152,
                        "max_segments": 64,
                        "max_duration_ms": 10000,
                        "tier": "recent",
                        "include_prior_boots": True,
                        "ranges": [
                            {
                                "lane": "flow",
                                "start_ms": now_ms - 3600000,
                                "end_ms": now_ms + 60000,
                                "newest_first": True,
                            }
                        ],
                    }
                ).encode()
                req = urllib.request.Request(
                    f"http://127.0.0.1:{api_port}/v4/pull",
                    data=body,
                    headers={"Authorization": f"Bearer {data_tok}", "Content-Type": "application/json"},
                    method="POST",
                )
                data = urllib.request.urlopen(req, timeout=10).read()
                pull_bytes += len(data)
                pull_ok += 1
            except Exception:
                pull_errors += 1
            time.sleep(1.5)

    poll_thread = threading.Thread(target=poll_loop, daemon=True)
    if ready:
        poll_thread.start()
        time.sleep(min(15, duration_s / 3))

        def slow_reader():
            try:
                now_ms = int(time.time() * 1000)
                body = json.dumps(
                    {
                        "schema_version": 1,
                        "shard": shard,
                        "request_id": "slow-1",
                        "max_payload_bytes": 2097152,
                        "max_segments": 64,
                        "max_duration_ms": 4000,
                        "tier": "recent",
                        "include_prior_boots": True,
                        "ranges": [
                            {
                                "lane": "flow",
                                "start_ms": now_ms - 3600000,
                                "end_ms": now_ms + 60000,
                                "newest_first": True,
                            }
                        ],
                    }
                ).encode()
                s = socket.create_connection(("127.0.0.1", api_port), timeout=5)
                req = (
                    f"POST /v4/pull HTTP/1.1\r\nHost: 127.0.0.1:{api_port}\r\n"
                    f"Authorization: Bearer {data_tok}\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
                ).encode() + body
                s.sendall(req)
                time.sleep(2.5)
                s.recv(64)
                s.close()
            except Exception:
                pass

        sr = threading.Thread(target=slow_reader, daemon=True)
        sr.start()
        time.sleep(0.5)
        for _ in range(4):
            h0 = time.perf_counter()
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{api_port}/health", timeout=2).read()
                slow_client_health_ms.append(round((time.perf_counter() - h0) * 1000, 2))
            except Exception:
                slow_client_health_ms.append(-1.0)
            time.sleep(0.3)
        sr.join(timeout=5)

        remaining = duration_s - (time.monotonic() - t_begin)
        if remaining > 0:
            time.sleep(remaining)

    stop_evt.set()
    if ready:
        poll_thread.join(timeout=10)
    ws_thread.join(timeout=5)

    # Extra 3s grace so collector completes any in-flight minute seal before final status snapshot
    final_status = {}
    if ready:
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{api_port}/v4/status",
                headers={"Authorization": f"Bearer {data_tok}"},
            )
            final_status = json.loads(urllib.request.urlopen(req, timeout=5).read())
        except Exception as e:
            final_status = {"error": str(e)}

    rest_srv.shutdown()
    ws_srv.close()

    res = {
        "collector_ready": ready,
        "ws_sent_events": ws_sent["count"],
        "ws_sent_bytes": ws_sent["bytes"],
        "ws_error": ws_sent["error"],
        "pull_ok": pull_ok,
        "pull_errors": pull_errors,
        "pull_bytes": pull_bytes,
        "health_latencies_ms": health_latencies_ms,
        "health_during_slow_client_ms": slow_client_health_ms,
        "status_sample_count": len(status_samples),
        "final_status": final_status,
    }
    out_json.write_text(json.dumps(res), encoding="utf-8")


def run_mock_feed_trial(
    bin_path: Path,
    exchange_info_path: Path,
    script_path: Path,
    shard: int,
    target_eps: int,
    duration_s: int,
    seal_worker: str,
    work_dir: Path,
) -> dict:
    data_dir = work_dir / f"s{shard}_{seal_worker}_{target_eps}eps"
    if data_dir.exists():
        shutil.rmtree(data_dir)
    data_dir.mkdir(parents=True)
    os.chmod(data_dir, 0o777)

    meta_dir = work_dir / f"meta_s{shard}_{seal_worker}_{target_eps}eps"
    if meta_dir.exists():
        shutil.rmtree(meta_dir)
    meta_dir.mkdir(parents=True)
    os.chmod(meta_dir, 0o777)

    rest_port = 18080
    ws_port = 18081
    api_port = 18082
    status_tok = "qual-status-token-012345678901234567890"
    data_tok = "qual-data-token-01234567890123456789012"
    now_utc = time.gmtime(time.time() - 5)
    end_utc = time.gmtime(time.time() + 3600)
    t_start_s = time.strftime("%Y-%m-%dT%H:%M:%SZ", now_utc)
    t_end_s = time.strftime("%Y-%m-%dT%H:%M:%SZ", end_utc)

    sidecar_name = f"jackal-v4-sidecar-s{shard}-{seal_worker}-{target_eps}"
    coll_name = f"jackal-v4-qual-s{shard}-{seal_worker}-{target_eps}"
    subprocess.run(["docker", "rm", "-f", coll_name, sidecar_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    sidecar_cmd = [
        "docker", "run", "-d", "--name", sidecar_name,
        "--mount", f"type=bind,source={script_path},target=/mock/runner.py,readonly",
        "--mount", f"type=bind,source={exchange_info_path},target=/mock/exchange_info.json,readonly",
        "--mount", f"type=bind,source={meta_dir},target=/out",
        "--entrypoint", "python3",
        SIDECAR_IMAGE,
        "/mock/runner.py", "--sidecar", "/mock/exchange_info.json",
        str(shard), str(target_eps), str(duration_s),
        str(rest_port), str(ws_port), str(api_port),
        data_tok, "/out/probe.json",
    ]
    subprocess.run(sidecar_cmd, check=True, stdout=subprocess.DEVNULL)
    time.sleep(0.8)

    coll_cmd = [
        "docker", "run", "-d", "--name", coll_name,
        "--network", f"container:{sidecar_name}",
        "--cpus=0.1",
        "--memory=256m",
        "--memory-swap=256m",
        "--mount", f"type=bind,source={data_dir},target=/data",
        "--mount", f"type=bind,source={bin_path},target=/app/jackal-collector,readonly",
        "-e", f"PORT={api_port}",
        "-e", "DATA_DIR=/data",
        "-e", f"SHARD={shard}",
        "-e", "SYMBOL_LIMIT=0",
        "-e", "ENABLE_DATA_API=1",
        "-e", "ENABLE_LOAD_TEST=1",
        "-e", "ENABLE_CONTINUOUS=0",
        "-e", f"TEST_START_UTC={t_start_s}",
        "-e", f"TEST_END_UTC={t_end_s}",
        "-e", f"SEAL_WORKER={seal_worker}",
        "-e", f"STATUS_TOKEN={status_tok}",
        "-e", f"DATA_TOKEN={data_tok}",
        "-e", "ALLOW_LOOPBACK_MOCK_FEED=1",
        "-e", f"EXCHANGE_REST_URL=http://127.0.0.1:{rest_port}/fapi/v1/exchangeInfo",
        "-e", f"EXCHANGE_WS_URL=ws://127.0.0.1:{ws_port}/market/stream",
        "debian:bookworm-slim",
        "/app/jackal-collector",
    ]
    subprocess.run(coll_cmd, check=True, stdout=subprocess.DEVNULL)

    try:
        # Wait for sidecar to complete and emit /out/probe.json
        rc = subprocess.run(["docker", "wait", sidecar_name], capture_output=True, text=True, timeout=duration_s + 90)
        if rc.returncode != 0 or rc.stdout.strip() != "0":
            logs = subprocess.run(["docker", "logs", sidecar_name], capture_output=True, text=True)
            raise RuntimeError(f"sidecar failed rc={rc.stdout.strip()} logs={logs.stdout}\n{logs.stderr}")

        probe = json.loads((meta_dir / "probe.json").read_text(encoding="utf-8"))
        cg_raw = subprocess.check_output(
            [
                "docker", "exec", coll_name, "sh", "-c",
                "cat /sys/fs/cgroup/cpu.max; echo ---; cat /sys/fs/cgroup/memory.max; echo ---; "
                "cat /sys/fs/cgroup/memory.peak; echo ---; cat /sys/fs/cgroup/cpu.stat; echo ---; df -Th /data",
            ],
            text=True,
        )
        oom_killed = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.State.OOMKilled}} {{.State.ExitCode}} {{.State.Status}}", coll_name],
            text=True,
        ).strip()
        coll_logs = subprocess.run(["docker", "logs", coll_name], capture_output=True, text=True)
    finally:
        subprocess.run(["docker", "rm", "-f", coll_name, sidecar_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    health_latencies_ms = probe.get("health_latencies_ms") or []
    good_h = sorted(x for x in health_latencies_ms if x >= 0)

    def pct(xs, p):
        if not xs:
            return None
        return xs[min(len(xs) - 1, int(len(xs) * p))]

    cg_parts = [p.strip() for p in cg_raw.split("---")]
    cpu_stat_map = {}
    if len(cg_parts) >= 4:
        for line in cg_parts[3].splitlines():
            k, _, v = line.partition(" ")
            if v.isdigit():
                cpu_stat_map[k] = int(v)

    final_status = probe.get("final_status") or {}
    ev = final_status.get("events") or {}
    sealed_gz_files = sorted(str(p.relative_to(data_dir)) for p in data_dir.rglob("*.gz"))
    sealed_gz_bytes = sum(p.stat().st_size for p in data_dir.rglob("*.gz"))

    return {
        "shard": shard,
        "seal_worker": seal_worker,
        "target_eps": target_eps,
        "duration_s": duration_s,
        "collector_ready": probe.get("collector_ready"),
        "sealed_gz_count": len(sealed_gz_files),
        "sealed_gz_bytes": sealed_gz_bytes,
        "status_sample_count": probe.get("status_sample_count"),
        "ws_sent_events": probe.get("ws_sent_events"),
        "ws_sent_bytes": probe.get("ws_sent_bytes"),
        "ws_error": probe.get("ws_error"),
        "collector_processed": ev.get("processed"),
        "collector_rejected_trades": ev.get("rejected_trades"),
        "collector_quarantined_frames": ev.get("quarantined_frames"),
        "collector_off_order_tick_trades": ev.get("off_order_tick_trades"),
        "collector_gap_events": ev.get("gap_events"),
        "collector_lag_p95_upper_ms": final_status.get("latency_p95_upper_ms"),
        "collector_max_seal_duration_us": final_status.get("max_seal_duration_us"),
        "collector_cpu_pct_of_0_1_vcpu": final_status.get("cpu_pct_of_0_1_vcpu"),
        "collector_peak_sample_cpu_pct": final_status.get("peak_sample_cpu_pct"),
        "collector_memory_bytes": final_status.get("memory_bytes"),
        "collector_host_state": final_status.get("host_state"),
        "collector_journal": final_status.get("journal"),
        "collector_api": final_status.get("api"),
        "concurrent_pull_ok": probe.get("pull_ok"),
        "concurrent_pull_errors": probe.get("pull_errors"),
        "concurrent_pull_bytes": probe.get("pull_bytes"),
        "health_probes_total": len(health_latencies_ms),
        "health_failures": sum(1 for x in health_latencies_ms if x < 0),
        "health_p50_ms": pct(good_h, 0.50),
        "health_p95_ms": pct(good_h, 0.95),
        "health_max_ms": good_h[-1] if good_h else None,
        "health_during_slow_client_ms": probe.get("health_during_slow_client_ms"),
        "cgroup_cpu_max": cg_parts[0] if len(cg_parts) > 0 else None,
        "cgroup_memory_max": int(cg_parts[1]) if len(cg_parts) > 1 and cg_parts[1].isdigit() else None,
        "cgroup_memory_peak": int(cg_parts[2]) if len(cg_parts) > 2 and cg_parts[2].isdigit() else None,
        "cgroup_cpu_stat": cpu_stat_map,
        "container_state": oom_killed,
        "disk_mount": cg_parts[4] if len(cg_parts) > 4 else None,
        "collector_stderr_tail": coll_logs.stderr[-400:] if coll_logs.stderr else "",
    }


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "--sidecar":
        sidecar_main()
        return

    bin_path = Path(sys.argv[1]).resolve()
    exchange_info = Path(sys.argv[2]).resolve()
    out_path = Path(sys.argv[3]).resolve()
    work_dir = Path(sys.argv[4]).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    script_path = Path(__file__).resolve()

    s0_count = len(parse_shard_symbols(exchange_info, 0))
    s1_count = len(parse_shard_symbols(exchange_info, 1))

    trials_spec = [
        (0, 307, 72, "inline"),
        (0, 307, 72, "threaded"),
        (0, 921, 72, "inline"),
        (0, 1536, 72, "inline"),
        (1, 208, 72, "inline"),
    ]
    results = []
    for i, (shard, eps, dur, worker) in enumerate(trials_spec, 1):
        print(f"[trial {i}/{len(trials_spec)}] shard {shard} {worker} {eps} ev/s ({dur}s)...", flush=True)
        res = run_mock_feed_trial(bin_path, exchange_info, script_path, shard, eps, dur, worker, work_dir)
        print(
            f"  -> sent={res['ws_sent_events']} proc={res['collector_processed']} "
            f"gz={res['sealed_gz_count']} pulls={res['concurrent_pull_ok']} "
            f"peak_MiB={round((res['cgroup_memory_peak'] or 0)/1048576, 2)} "
            f"lag_p95_ms={res['collector_lag_p95_upper_ms']} h_p95_ms={res['health_p95_ms']} "
            f"state={res['container_state']}",
            flush=True,
        )
        results.append(res)

    report = {
        "schema": "openbot-v4-concurrent-docker-qual-v1",
        "scope": "Real jackal-collector V4 Linux binary inside --cpus=0.1 --memory=256m --memory-swap=256m ext4 Docker containers sharing loopback netns with an isolated mock Binance REST+WS sidecar (real 517-symbol universe), concurrent HTTP /v4/status + /v4/pull sync, and slow-client /health probes.",
        "universe": {"shard0": s0_count, "shard1": s1_count, "total": s0_count + s1_count},
        "trials": results,
    }
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
