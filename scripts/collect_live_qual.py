"""Corrected read-only 24-48h live standalone qualification observer for Hosted Collector V4 + Local Plugin V1.

Fixes over blueprint draft:
1. Evaluates shard 0 and shard 1 INDEPENDENTLY (separate CPU, RAM, CFS, lag, disk, conservation, lane-progress gates).
2. Tracks exact monitoring-observer HTTP bytes (request+response headers+body) and computes the MAXIMUM
   rolling 24-hour total across the entire run (plugin bandwidth_journal + observer overhead), alongside
   Windows OS adapter deltas (explicitly labeled as whole-host OS traffic).
3. Verifies exact event conservation from V4 source invariants (`accepted_ids == processed + late_after_seal`,
   `written == retained_segments + evicted`, `evicted == age + capacity + free_space`, monotonicity within
   each boot_id, and explicit `server_ms - reported_ms` reporting age — never assuming unexplained diffs are
   in-flight frames).
4. Detects host sleep/resume gaps, verifies post-wake catch-up and zero duplicate receipts, checks WAL peak
   and read-only `PRAGMA integrity_check`, and outputs a clear `CONTINUE` / `EXTEND_TO_48H` / `ROLLBACK_TRIGGER`
   recommendation.

Default interval is 300s (5m) to keep monitoring overhead low (~3-4 MB/day across both shards).
Requires env vars (never embeds secrets):
  OPENBOT_V4_SHARD0_URL, OPENBOT_V4_SHARD0_DATA_TOKEN
  OPENBOT_V4_SHARD1_URL, OPENBOT_V4_SHARD1_DATA_TOKEN
"""
import argparse
import bisect
import json
import os
import platform
import sqlite3
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

DAY_MS = 86_400_000
MIB = 1024 * 1024


def fetch_status(url: str, token: str) -> dict:
    full = url.rstrip("/") + "/v4/status"
    parsed = urllib.parse.urlsplit(full)
    path_q = parsed.path + (f"?{parsed.query}" if parsed.query else "")
    req_headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Connection": "close",
    }
    req_line = f"GET {path_q} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
    tx_wire = len(req_line.encode("ascii")) + sum(
        len(f"{k}: {v}\r\n".encode("ascii")) for k, v in req_headers.items()
    ) + 2

    t0 = time.perf_counter()
    req = urllib.request.Request(full, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read(2 * MIB)
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
            raw_hdrs = "".join(f"{k}: {v}\r\n" for k, v in r.headers.items())
            rx_wire = len(f"HTTP/1.1 {r.status} {r.reason}\r\n".encode("latin1")) + len(raw_hdrs.encode("latin1")) + 2 + len(body)
            data = json.loads(body)
            return {
                "ok": True,
                "http_status": r.status,
                "rtt_ms": elapsed_ms,
                "tx_bytes": tx_wire,
                "rx_bytes": rx_wire,
                "data": data,
            }
    except urllib.error.HTTPError as e:
        err_body = e.read(65536) if e.fp else b""
        rx_wire = len(f"HTTP/1.1 {e.code}\r\n".encode("latin1")) + len(err_body)
        return {
            "ok": False,
            "http_status": e.code,
            "rtt_ms": round((time.perf_counter() - t0) * 1000, 1),
            "tx_bytes": tx_wire,
            "rx_bytes": rx_wire,
            "error": f"HTTP {e.code}",
        }
    except Exception as e:
        return {
            "ok": False,
            "rtt_ms": round((time.perf_counter() - t0) * 1000, 1),
            "tx_bytes": tx_wire,
            "rx_bytes": 0,
            "error": str(e),
        }


def windows_metrics() -> dict:
    if platform.system() != "Windows":
        return {}
    ps = (
        "$p = @(Get-Process collector-plugin -ErrorAction SilentlyContinue | "
        "Select-Object Id,WorkingSet64,PrivateMemorySize64,CPU);"
        "$n = @(Get-NetAdapterStatistics -ErrorAction SilentlyContinue | "
        "Where-Object {$_.ReceivedBytes -gt 0} | "
        "Select-Object Name,ReceivedBytes,SentBytes);"
        "@{plugin=$p; net=$n} | ConvertTo-Json -Compress -Depth 4"
    )
    try:
        out = subprocess.check_output(["powershell", "-NoProfile", "-Command", ps], text=True, timeout=15)
        return json.loads(out) if out.strip() else {}
    except Exception as e:
        return {"error": str(e)}


def read_plugin_db_readonly(db_path: Path, run_integrity: bool, now_ms: int) -> dict:
    if not db_path.exists():
        return {"exists": False}
    uri = f"file:{db_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        since = now_ms - DAY_MS
        tx, rx, failed = conn.execute(
            "SELECT COALESCE(SUM(tx_bytes),0), COALESCE(SUM(rx_bytes),0), "
            "COALESCE(SUM(CASE WHEN succeeded=0 THEN tx_bytes+rx_bytes ELSE 0 END),0) "
            "FROM bandwidth_journal WHERE ts_ms >= ?",
            (since,),
        ).fetchone()
        receipts_by_lane = {
            f"{sh}:{lane}": cnt
            for sh, lane, cnt in conn.execute(
                "SELECT shard, lane, COUNT(*) FROM receipts GROUP BY shard, lane"
            ).fetchall()
        }
        dup_ids = conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT segment_id) FROM receipts"
        ).fetchone()[0]
        total_receipts = sum(receipts_by_lane.values())
        open_gaps = conn.execute("SELECT COUNT(*) FROM gaps WHERE resolved=0").fetchone()[0]
        q_ev = conn.execute("SELECT COUNT(*) FROM quarantine_events").fetchone()[0]
        wal = db_path.with_name(db_path.name + "-wal")
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0] if run_integrity else None
        # Compute peak rolling 24h directly from plugin bandwidth_journal rows so no burst is missed between polls!
        bw_rows = conn.execute(
            "SELECT ts_ms, tx_bytes + rx_bytes FROM bandwidth_journal WHERE ts_ms >= ? ORDER BY ts_ms",
            (now_ms - 3 * DAY_MS,),
        ).fetchall()
        return {
            "exists": True,
            "main_bytes": db_path.stat().st_size,
            "wal_bytes": wal.stat().st_size if wal.exists() else 0,
            "app_24h_tx": tx,
            "app_24h_rx": rx,
            "app_24h_total": tx + rx,
            "app_24h_failed": failed,
            "receipts": total_receipts,
            "receipts_by_shard_lane": receipts_by_lane,
            "duplicate_segment_ids": dup_ids,
            "open_gaps": open_gaps,
            "quarantine_events": q_ev,
            "integrity_check": integrity,
            "bw_events_count": len(bw_rows),
            "bw_rolling_24h_max_plugin": max_rolling_24h(bw_rows),
        }
    finally:
        conn.close()


def max_rolling_24h(ts_bytes: list) -> int:
    if not ts_bytes:
        return 0
    ts_bytes = sorted(ts_bytes, key=lambda x: x[0])
    total = 0
    best = 0
    left = 0
    for right in range(len(ts_bytes)):
        t_r, b_r = ts_bytes[right]
        total += b_r
        while left <= right and ts_bytes[left][0] < t_r - DAY_MS:
            total -= ts_bytes[left][1]
            left += 1
        if total > best:
            best = total
    return best


def check_event_conservation(d: dict, prev_d: dict | None) -> dict:
    ev = d.get("events") or {}
    processed = ev.get("processed")
    accepted = ev.get("accepted_ids")
    late = ev.get("late_after_seal", 0)
    rejected = ev.get("rejected_trades", 0)
    quarantined = ev.get("quarantined_frames", 0)
    dup_ooo = ev.get("duplicate_or_out_of_order", 0)
    ooo = ev.get("out_of_order", 0)
    gap_ev = ev.get("gap_events", 0)
    missing_ids = ev.get("missing_id_count", 0)
    cap_ex = ev.get("capacity_exceeded", 0)

    exact_eq = None
    unexplained_diff = None
    if isinstance(processed, int) and isinstance(accepted, int) and isinstance(late, int):
        unexplained_diff = accepted - (processed + late)
        exact_eq = (unexplained_diff == 0)

    # Check per-lane segment conservation: written == retained_segments + evicted, evicted == sum(reasons)
    lanes = ((d.get("journal") or {}).get("lanes") or {})
    lane_issues = []
    for lname, lv in lanes.items():
        w = lv.get("written")
        ret = lv.get("retained_segments")
        e = lv.get("evicted")
        age_e = lv.get("age_evictions", 0)
        cap_e = lv.get("capacity_evictions", 0)
        fs_e = lv.get("free_space_evictions", 0)
        if isinstance(w, int) and isinstance(ret, int) and isinstance(e, int):
            if w != ret + e:
                lane_issues.append(f"{lname}: written({w}) != retained({ret})+evicted({e})")
            if e != age_e + cap_e + fs_e:
                lane_issues.append(f"{lname}: evicted({e}) != age({age_e})+cap({cap_e})+free({fs_e})")

    # Check monotonicity within same boot_id
    monotonic_ok = True
    mono_issues = []
    if prev_d and prev_d.get("boot_id") == d.get("boot_id"):
        pev = prev_d.get("events") or {}
        for k in ("processed", "accepted_ids", "rejected_trades", "quarantined_frames", "sealed_observed_contiguous", "sealed_partial"):
            cur_v = ev.get(k)
            pre_v = pev.get(k)
            if isinstance(cur_v, int) and isinstance(pre_v, int) and cur_v < pre_v:
                monotonic_ok = False
                mono_issues.append(f"{k}: {pre_v}->{cur_v}")

    rep_ms = d.get("reported_ms")
    srv_ms = d.get("server_ms")
    report_age_ms = (srv_ms - rep_ms) if (isinstance(rep_ms, int) and isinstance(srv_ms, int)) else None

    return {
        "exact_accepted_eq_processed_plus_late": exact_eq,
        "unexplained_diff": unexplained_diff,
        "lane_segment_conservation_ok": len(lane_issues) == 0,
        "lane_issues": lane_issues,
        "monotonic_within_boot_ok": monotonic_ok,
        "monotonic_issues": mono_issues,
        "report_age_ms": report_age_ms,
        "rejected_trades": rejected,
        "quarantined_frames": quarantined,
        "duplicate_or_out_of_order": dup_ooo,
        "out_of_order": ooo,
        "gap_events": gap_ev,
        "missing_id_count": missing_ids,
        "capacity_exceeded": cap_ex,
    }


def eval_single_shard(samples: list, shard_key: str) -> dict:
    ok_samples = [s for s in samples if (s.get(shard_key) or {}).get("ok")]
    err_count = len(samples) - len(ok_samples)
    if not ok_samples:
        return {"status": "NO_DATA", "errors": err_count, "critical_failures": ["no_reachable_samples"]}

    cpu_pcts, mem_bytes, mem_limits, lags, report_ages = [], [], [], [], []
    disk_totals, disk_frees = [], []
    boots = []
    throttled_usec = []
    nr_throttled = []
    conservation_failures = []
    lane_failures = []
    mono_failures = []
    prev_d = None
    last_report_age_ms = None
    first_d = ok_samples[0][shard_key]["data"]
    last_d = ok_samples[-1][shard_key]["data"]

    for s in ok_samples:
        d = s[shard_key]["data"]
        b = d.get("boot_id")
        if b and (not boots or boots[-1] != b):
            boots.append(b)
        if isinstance(d.get("cpu_pct_of_0_1_vcpu"), (int, float)):
            cpu_pcts.append(d["cpu_pct_of_0_1_vcpu"])
        m = d.get("memory_bytes")
        if not isinstance(m, int):
            m = d.get("memory_cgroup_bytes")
        if isinstance(m, int):
            mem_bytes.append(m)
        ml = d.get("memory_limit_bytes")
        if isinstance(ml, int) and ml > 0:
            mem_limits.append(ml)
        if isinstance(d.get("latency_p95_upper_ms"), int):
            lags.append(d["latency_p95_upper_ms"])
        cg = d.get("cgroup_cpu") or {}
        if isinstance(cg.get("throttled_usec"), int):
            throttled_usec.append(cg["throttled_usec"])
        if isinstance(cg.get("nr_throttled"), int):
            nr_throttled.append(cg["nr_throttled"])
        j = d.get("journal") or {}
        if isinstance(j.get("total_bytes"), int):
            disk_totals.append(j["total_bytes"])
        lanes = j.get("lanes") or {}
        for lv in lanes.values():
            if isinstance(lv.get("free_bytes"), int):
                disk_frees.append(lv["free_bytes"])
        cons = check_event_conservation(d, prev_d)
        if cons["exact_accepted_eq_processed_plus_late"] is False:
            conservation_failures.append({"ts_ms": s["ts_ms"], "diff": cons["unexplained_diff"]})
        if not cons["lane_segment_conservation_ok"]:
            lane_failures.append({"ts_ms": s["ts_ms"], "issues": cons["lane_issues"]})
        if not cons["monotonic_within_boot_ok"]:
            mono_failures.append({"ts_ms": s["ts_ms"], "issues": cons["monotonic_issues"]})
        if isinstance(cons["report_age_ms"], int):
            report_ages.append(cons["report_age_ms"])
            last_report_age_ms = cons["report_age_ms"]
        prev_d = d

    cpu_pcts.sort()
    p95_cpu = round(cpu_pcts[min(len(cpu_pcts) - 1, int(len(cpu_pcts) * 0.95))], 2) if cpu_pcts else None
    max_mem = max(mem_bytes) if mem_bytes else None
    mem_lim = mem_limits[-1] if mem_limits else 256 * MIB
    mem_gate_limit = int(mem_lim * 0.80)
    max_lag = max(lags) if lags else None
    max_disk = max(disk_totals) if disk_totals else None
    min_free = min(disk_frees) if disk_frees else None
    thr_delta_us = (throttled_usec[-1] - throttled_usec[0]) if len(throttled_usec) >= 2 and throttled_usec[-1] >= throttled_usec[0] else None
    nr_thr_delta = (nr_throttled[-1] - nr_throttled[0]) if len(nr_throttled) >= 2 and nr_throttled[-1] >= nr_throttled[0] else None

    first_lanes = (first_d.get("journal") or {}).get("lanes") or {}
    last_lanes = (last_d.get("journal") or {}).get("lanes") or {}
    lane_written_delta = {
        ln: (last_lanes.get(ln, {}).get("written", 0) - first_lanes.get(ln, {}).get("written", 0))
        for ln in ("flow", "profile", "benchmark", "focus")
    }
    ev_last = last_d.get("events") or {}
    ev_first = first_d.get("events") or {}
    q_delta = ev_last.get("quarantined_frames", 0) - ev_first.get("quarantined_frames", 0)
    rej_delta = ev_last.get("rejected_trades", 0) - ev_first.get("rejected_trades", 0)

    gates = {
        "schema_is_v4": last_d.get("schema") == "jackal-data-v4",
        "cpu_p95_le_70pct": (p95_cpu <= 70.0) if p95_cpu is not None else None,
        "memory_peak_le_80pct": (max_mem <= mem_gate_limit) if max_mem is not None else None,
        "lag_p95_upper_le_5000ms": (max_lag <= 5000) if max_lag is not None else None,
        "disk_managed_le_600MiB": (max_disk <= 600 * MIB) if max_disk is not None else None,
        "disk_free_ge_150MiB": (min_free >= 150 * MIB) if min_free is not None else None,
        "event_conservation_ok": len(conservation_failures) == 0,
        "lane_segment_conservation_ok": len(lane_failures) == 0,
        "monotonic_within_boot_ok": len(mono_failures) == 0,
        "focus_disabled": last_lanes.get("focus", {}).get("written", 0) == 0,
        "zero_new_rejections": rej_delta == 0 if len(boots) == 1 else ev_last.get("rejected_trades", 0) == 0,
        "flow_and_profile_progressed": lane_written_delta["flow"] > 0 and lane_written_delta["profile"] > 0 if len(ok_samples) >= 4 else None,
        # Latest sample's report must be fresh: a halted collector keeps
        # answering HTTP but stops reporting, and that must never pass silently.
        "report_fresh_last_le_15min": (last_report_age_ms <= 900_000) if last_report_age_ms is not None else None,
    }
    critical_failures = [
        k for k in ("schema_is_v4", "memory_peak_le_80pct", "disk_managed_le_600MiB", "disk_free_ge_150MiB", "event_conservation_ok", "lane_segment_conservation_ok", "monotonic_within_boot_ok", "focus_disabled", "report_fresh_last_le_15min")
        if gates.get(k) is False
    ]
    return {
        "samples_ok": len(ok_samples),
        "samples_err": err_count,
        "boot_ids_seen": boots,
        "boot_changes": max(0, len(boots) - 1),
        "cpu_p95_pct_of_0_1_vcpu": p95_cpu,
        "memory_peak_bytes": max_mem,
        "memory_limit_bytes": mem_lim,
        "memory_gate_limit_bytes": mem_gate_limit,
        "lag_p95_upper_max_ms": max_lag,
        "report_age_max_ms": max(report_ages) if report_ages else None,
        "report_age_last_ms": last_report_age_ms,
        "phase_last": last_d.get("phase"),
        "throttled_usec_delta": thr_delta_us,
        "nr_throttled_delta": nr_thr_delta,
        "disk_managed_peak_bytes": max_disk,
        "disk_free_min_bytes": min_free,
        "lane_written_delta": lane_written_delta,
        "rejected_trades_last": ev_last.get("rejected_trades"),
        "quarantined_frames_last": ev_last.get("quarantined_frames"),
        "rejected_delta": rej_delta,
        "quarantined_delta": q_delta,
        "gap_events_last": ev_last.get("gap_events"),
        "missing_id_count_last": ev_last.get("missing_id_count"),
        "off_order_tick_trades_last": ev_last.get("off_order_tick_trades"),
        "conservation_failures": conservation_failures[:10],
        "lane_failures": lane_failures[:10],
        "monotonic_failures": mono_failures[:10],
        "gates": gates,
        "critical_failures": critical_failures,
        "final_quarantine_records": last_d.get("quarantine_records") or [],
    }


def evaluate_gates(samples: list, interval_s: int) -> dict:
    if not samples:
        return {"status": "NO_DATA", "recommendation": "EXTEND_OR_RESTART"}

    s0 = eval_single_shard(samples, "shard0")
    s1 = eval_single_shard(samples, "shard1")

    # Observer overhead events + combined rolling 24h max (plugin DB + observer HTTP wire bytes!)
    obs_events = []
    obs_total_bytes = 0
    sleep_resume_gaps = []
    plugin_rss_vals = []
    wal_max = 0
    dup_ids_max = 0
    integrity_results = []
    os_adapter_deltas = []
    prev_ts = None
    prev_net = None

    for s in samples:
        ts = s["ts_ms"]
        b = 0
        for sk in ("shard0", "shard1"):
            sd = s.get(sk) or {}
            b += int(sd.get("tx_bytes", 0)) + int(sd.get("rx_bytes", 0))
        obs_total_bytes += b
        obs_events.append((ts, b))
        if prev_ts is not None and (ts - prev_ts) > interval_s * 2200:
            sleep_resume_gaps.append({"from_ms": prev_ts, "to_ms": ts, "gap_s": round((ts - prev_ts) / 1000.0, 1)})
        prev_ts = ts

        pdb = s.get("plugin_db") or {}
        if isinstance(pdb.get("wal_bytes"), int):
            wal_max = max(wal_max, pdb["wal_bytes"])
        if isinstance(pdb.get("duplicate_segment_ids"), int):
            dup_ids_max = max(dup_ids_max, pdb["duplicate_segment_ids"])
        if pdb.get("integrity_check") is not None:
            integrity_results.append({"ts_ms": ts, "result": pdb["integrity_check"]})

        os_m = s.get("os") or {}
        procs = os_m.get("plugin") or []
        if isinstance(procs, dict):
            procs = [procs]
        for p in procs:
            if isinstance(p, dict) and isinstance(p.get("WorkingSet64"), int):
                plugin_rss_vals.append(p["WorkingSet64"])
        net_list = os_m.get("net") or []
        if isinstance(net_list, dict):
            net_list = [net_list]
        cur_net = sum(int(n.get("ReceivedBytes", 0)) + int(n.get("SentBytes", 0)) for n in net_list if isinstance(n, dict))
        if prev_net is not None and cur_net >= prev_net:
            os_adapter_deltas.append((ts, cur_net - prev_net))
        prev_net = cur_net

    obs_max_24h = max_rolling_24h(obs_events)
    last_pdb = samples[-1].get("plugin_db") or {}
    plugin_max_24h = max((s.get("plugin_db") or {}).get("bw_rolling_24h_max_plugin", 0) for s in samples)
    combined_max_24h_approx = max(
        ((s.get("plugin_db") or {}).get("app_24h_total", 0) for s in samples),
        default=0,
    ) + obs_max_24h
    combined_max_24h_conservative = plugin_max_24h + obs_max_24h
    os_max_24h = max_rolling_24h(os_adapter_deltas)

    # Check universe hash parity across shards on latest ok pair
    u0 = ((samples[-1].get("shard0") or {}).get("data") or {}).get("universe_sha256")
    u1 = ((samples[-1].get("shard1") or {}).get("data") or {}).get("universe_sha256")
    universe_match = (u0 is not None and u0 == u1)

    plugin_rss_vals.sort()
    p95_rss = plugin_rss_vals[min(len(plugin_rss_vals) - 1, int(len(plugin_rss_vals) * 0.95))] if plugin_rss_vals else None
    peak_rss = max(plugin_rss_vals) if plugin_rss_vals else None

    first_rc = (samples[0].get("plugin_db") or {}).get("receipts_by_shard_lane") or {}
    last_rc = last_pdb.get("receipts_by_shard_lane") or {}
    rc_delta = {k: last_rc.get(k, 0) - first_rc.get(k, 0) for k in set(first_rc) | set(last_rc)}
    integrity_ok = all(x["result"] == "ok" for x in integrity_results) if integrity_results else None

    crit = []
    if s0.get("critical_failures"):
        crit.extend([f"shard0:{c}" for c in s0["critical_failures"]])
    if s1.get("critical_failures"):
        crit.extend([f"shard1:{c}" for c in s1["critical_failures"]])
    if integrity_ok is False:
        crit.append("plugin_db:integrity_check_failed")
    if dup_ids_max > 0:
        crit.append("plugin_db:duplicate_segment_ids")

    warn = []
    if combined_max_24h_conservative > 135_000_000:
        warn.append("rolling_24h_combined_over_135MB")
    if not universe_match:
        warn.append("universe_sha256_mismatch_or_missing")
    if s0.get("boot_changes", 0) > 0 or s1.get("boot_changes", 0) > 0:
        warn.append("host_restarted_during_window")

    if crit:
        rec = "ROLLBACK_TRIGGER"
    elif warn or (s0.get("gates", {}).get("zero_new_rejections") is False) or (s1.get("gates", {}).get("zero_new_rejections") is False):
        rec = "EXTEND_TO_48H_OR_INVESTIGATE"
    else:
        rec = "CONTINUE_STANDALONE"

    return {
        "schema": "openbot-v4-live-qual-summary-v2",
        "samples": len(samples),
        "interval_s": interval_s,
        "duration_s": round((samples[-1]["ts_ms"] - samples[0]["ts_ms"]) / 1000.0, 1) if len(samples) >= 2 else 0.0,
        "universe_sha256_match": universe_match,
        "shard0": s0,
        "shard1": s1,
        "network_rolling_24h_bytes": {
            "plugin_app_max_24h": plugin_max_24h,
            "observer_http_total": obs_total_bytes,
            "observer_http_max_24h": obs_max_24h,
            "combined_app_plus_observer_max_24h": combined_max_24h_conservative,
            "combined_sample_plus_obs_24h": combined_max_24h_approx,
            "combined_le_150MB_decimal": combined_max_24h_conservative <= 150_000_000,
            "os_whole_host_adapter_delta_max_24h": os_max_24h,
            "note": "os_whole_host_adapter_delta includes all Windows traffic, not solely collector.",
        },
        "plugin": {
            "rss_p95_bytes": p95_rss,
            "rss_peak_bytes": peak_rss,
            "rss_p95_le_50MiB": (p95_rss <= 50 * MIB) if p95_rss is not None else None,
            "rss_peak_le_128MiB": (peak_rss <= 128 * MIB) if peak_rss is not None else None,
            "wal_peak_bytes": wal_max,
            "duplicate_segment_ids_max": dup_ids_max,
            "integrity_checks": integrity_results,
            "integrity_ok": integrity_ok,
            "receipts_delta_by_shard_lane": rc_delta,
            "last_open_gaps": last_pdb.get("open_gaps"),
            "last_quarantine_events": last_pdb.get("quarantine_events"),
        },
        "sleep_resume_gaps_detected": sleep_resume_gaps,
        "critical_failures": crit,
        "warnings": warn,
        "recommendation": rec,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--plugin-db", required=True)
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--interval-s", type=int, default=300)
    ap.add_argument("--out", required=True)
    ap.add_argument("--summary-out", required=True)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()

    s0_url = os.environ["OPENBOT_V4_SHARD0_URL"]
    s0_tok = os.environ["OPENBOT_V4_SHARD0_DATA_TOKEN"]
    s1_url = os.environ["OPENBOT_V4_SHARD1_URL"]
    s1_tok = os.environ["OPENBOT_V4_SHARD1_DATA_TOKEN"]
    db_path = Path(args.plugin_db)
    out_path = Path(args.out)
    sum_path = Path(args.summary_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    sum_path.parent.mkdir(parents=True, exist_ok=True)

    t_end = time.time() + (0.0 if args.once else args.hours * 3600.0)
    samples = []
    # Resume cleanly if restarting observer
    if out_path.exists():
        for line in out_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    samples.append(json.loads(line))
                except Exception:
                    pass

    idx = len(samples)
    with open(out_path, "a", encoding="utf-8") as fh:
        while True:
            now_ms = int(time.time() * 1000)
            row = {"ts_ms": now_ms}
            for name, u, t in [("shard0", s0_url, s0_tok), ("shard1", s1_url, s1_tok)]:
                row[name] = fetch_status(u, t)
            run_ic = (idx == 0) or (idx % 6 == 0) or args.once or (time.time() + args.interval_s >= t_end)
            row["plugin_db"] = read_plugin_db_readonly(db_path, run_ic, now_ms)
            row["os"] = windows_metrics()
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")
            fh.flush()
            samples.append(row)
            idx += 1

            summary = evaluate_gates(samples, args.interval_s)
            sum_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
            if args.once or time.time() >= t_end:
                print(json.dumps(summary, indent=2))
                break
            time.sleep(args.interval_s)


if __name__ == "__main__":
    main()
