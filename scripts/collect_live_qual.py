"""Read-only 24-48h live standalone qualification observer for Hosted Collector V4 + Local Plugin V1.

Does NOT modify hosted services, OpenBot, leases, or production DBs.
Requires explicit owner-supplied env vars (never embeds secrets):
  OPENBOT_V4_SHARD0_URL, OPENBOT_V4_SHARD0_DATA_TOKEN
  OPENBOT_V4_SHARD1_URL, OPENBOT_V4_SHARD1_DATA_TOKEN

Usage:
  python scripts/collect_live_qual.py --plugin-db C:\\OpenBotCollectorV4\\data\\collector_v4.sqlite3 --hours 24 --interval-s 60 --out live_qual_log.jsonl
"""
import argparse
import json
import os
import platform
import sqlite3
import subprocess
import time
import urllib.request
from pathlib import Path


def fetch_status(url: str, token: str) -> dict:
    t0 = time.perf_counter()
    req = urllib.request.Request(
        url.rstrip("/") + "/v4/status",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        body = r.read(2 * 1024 * 1024)
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        data = json.loads(body)
        return {"ok": True, "http_status": r.status, "rtt_ms": elapsed_ms, "bytes": len(body), "data": data}


def windows_metrics() -> dict:
    if platform.system() != "Windows":
        return {}
    ps = (
        "$p = Get-Process collector-plugin -ErrorAction SilentlyContinue | Select-Object Id,WorkingSet64,PrivateMemorySize64,CPU;"
        "$n = Get-NetAdapterStatistics -ErrorAction SilentlyContinue | Where-Object {$_.ReceivedBytes -gt 0} | Select-Object Name,ReceivedBytes,SentBytes;"
        "@{plugin=$p; net=$n} | ConvertTo-Json -Compress -Depth 4"
    )
    try:
        out = subprocess.check_output(["powershell", "-NoProfile", "-Command", ps], text=True, timeout=10)
        return json.loads(out) if out.strip() else {}
    except Exception as e:
        return {"error": str(e)}


def read_plugin_db_readonly(db_path: Path) -> dict:
    if not db_path.exists():
        return {"exists": False}
    uri = f"file:{db_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        since = int(time.time() * 1000) - 86_400_000
        tx, rx, failed = conn.execute(
            "SELECT COALESCE(SUM(tx_bytes),0), COALESCE(SUM(rx_bytes),0), "
            "COALESCE(SUM(CASE WHEN succeeded=0 THEN tx_bytes+rx_bytes ELSE 0 END),0) "
            "FROM bandwidth_journal WHERE ts_ms >= ?",
            (since,),
        ).fetchone()
        receipts = conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]
        open_gaps = conn.execute("SELECT COUNT(*) FROM gaps WHERE resolved=0").fetchone()[0]
        q_ev = conn.execute("SELECT COUNT(*) FROM quarantine_events").fetchone()[0]
        wal = db_path.with_name(db_path.name + "-wal")
        return {
            "exists": True,
            "main_bytes": db_path.stat().st_size,
            "wal_bytes": wal.stat().st_size if wal.exists() else 0,
            "app_24h_tx": tx,
            "app_24h_rx": rx,
            "app_24h_total": tx + rx,
            "app_24h_failed": failed,
            "receipts": receipts,
            "open_gaps": open_gaps,
            "quarantine_events": q_ev,
        }
    finally:
        conn.close()


def evaluate_gates(samples: list) -> dict:
    if not samples:
        return {"status": "NO_DATA"}
    cpu_pcts = []
    mem_peaks = []
    lags = []
    throttled_delta = {}
    for s in samples:
        for k in ("shard0", "shard1"):
            d = (s.get(k) or {}).get("data") or {}
            if isinstance(d.get("cpu_pct_of_0_1_vcpu"), (int, float)):
                cpu_pcts.append(d["cpu_pct_of_0_1_vcpu"])
            if isinstance(d.get("memory_bytes"), int):
                mem_peaks.append(d["memory_bytes"])
            if isinstance(d.get("latency_p95_upper_ms"), int):
                lags.append(d["latency_p95_upper_ms"])
            cg = d.get("cgroup_cpu") or {}
            if isinstance(cg.get("throttled_usec"), int):
                throttled_delta.setdefault(k, []).append(cg["throttled_usec"])
    cpu_pcts.sort()
    p95_cpu = cpu_pcts[int(len(cpu_pcts) * 0.95)] if cpu_pcts else None
    max_mem = max(mem_peaks) if mem_peaks else None
    max_lag = max(lags) if lags else None
    last_app_24h = (samples[-1].get("plugin_db") or {}).get("app_24h_total")
    return {
        "samples": len(samples),
        "cpu_p95_pct_of_0_1_vcpu": p95_cpu,
        "cpu_gate_le_70pct": (p95_cpu <= 70.0) if p95_cpu is not None else None,
        "memory_peak_bytes": max_mem,
        "memory_gate_le_204MiB": (max_mem <= 204 * 1024 * 1024) if max_mem is not None else None,
        "lag_p95_upper_max_ms": max_lag,
        "lag_gate_le_5000ms": (max_lag <= 5000) if max_lag is not None else None,
        "app_24h_bytes_last": last_app_24h,
        "app_24h_gate_le_135MB": (last_app_24h <= 135_000_000) if last_app_24h is not None else None,
        "throttled_usec_delta": {k: v[-1] - v[0] for k, v in throttled_delta.items() if len(v) >= 2},
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--plugin-db", required=True)
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--interval-s", type=int, default=60)
    ap.add_argument("--out", default="live_qual_samples.jsonl")
    ap.add_argument("--summary-out", default="live_qual_summary.json")
    args = ap.parse_args()

    s0_url = os.environ["OPENBOT_V4_SHARD0_URL"]
    s0_tok = os.environ["OPENBOT_V4_SHARD0_DATA_TOKEN"]
    s1_url = os.environ["OPENBOT_V4_SHARD1_URL"]
    s1_tok = os.environ["OPENBOT_V4_SHARD1_DATA_TOKEN"]
    db_path = Path(args.plugin_db)

    t_end = time.time() + args.hours * 3600.0
    samples = []
    with open(args.out, "a", encoding="utf-8") as fh:
        while time.time() < t_end:
            row = {"ts_ms": int(time.time() * 1000)}
            for name, u, t in [("shard0", s0_url, s0_tok), ("shard1", s1_url, s1_tok)]:
                try:
                    row[name] = fetch_status(u, t)
                except Exception as e:
                    row[name] = {"ok": False, "error": str(e)}
            row["plugin_db"] = read_plugin_db_readonly(db_path)
            row["os"] = windows_metrics()
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")
            fh.flush()
            samples.append(row)
            time.sleep(args.interval_s)

    summary = evaluate_gates(samples)
    Path(args.summary_out).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
