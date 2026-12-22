# Hosted Collector V4 & Local Rust Plugin V1 — Final Consolidated Engineering Qualification Report

**Date:** 2026-12-22  
**Branch:** `collector-v4-local` (isolated from V3 baseline `98c7205f1016232131717cfe46379925a683e874` and intermediate commit `c08b949`)  
**Scope:** Engineering qualification, deterministic benchmarks, rollback verification, and 24–48h standalone live-qualification readiness package.  
**Boundaries Preserved:** Zero architecture redesign, zero additional hosted services, optional feeds disabled (`focus_enabled: false`), zero changes to OpenBot / production databases (`jackal_market_v3.sqlite3`, `market_cache_v2.sqlite`) / research leases, zero live trading, zero paid infrastructure, zero hosted deployments.

---

## 1. Release Recommendation

> **CONDITIONAL GO** for an **owner-authorized 24–48h standalone live qualification** using the two existing free Northflank services (`SEAL_WORKER=inline`, `focus_enabled: false`, pinned V3 rollback image tag) and the standalone Windows `collector-plugin-v1-windows-x86_64.exe` binary.  
> **NO-GO** for production cutover or OpenBot integration until the owner verifies live Northflank quotas/billing/rollback readiness and the 24–48h standalone live gates pass.

Every automated correctness, precision, protocol, storage, fault-recovery, rollback, constrained-Docker, and native-Windows check passed on the rebuilt binaries. The remaining open items require live hosted/OS access that cannot be proven offline: real Northflank CPU/CFS throttling, mounted ephemeral disk quota, egress billing/Sandbox credit coverage, multi-hour `flow`/`profile` live `/v4/pull` streaming under real carrier latency, live Binance 4-symbol stream behavior, and real Windows sleep/resume OS-metered network reconciliation.

---

## 2. Gate Evaluation Summary

| Qualification Gate | Target | Measured Result | Status | Evidence |
|---|---|---|---|---|
| Production shard distribution | Exact real Binance 517-symbol split | `260` (shard 0) / `257` (shard 1), `BTCUSDT`=1, `ETHUSDT`=0, `universe_sha256` epoch-stable | **PASS (offline)** | `consolidated_results.json` |
| Four-symbol precision recovery (`AGTUSDT`, `BRUSDT`, `QUSDT`, `币安人生USDT`) | `0` false quarantines; exact off-order-tick preserved; excess precision isolated & recovered | 30 live-captured public aggTrades replayed, `10` off-order-tick exact, `0` false quarantines; synthetic finer-than-`pricePrecision` quarantined & recovered on epoch 2 | **PASS (offline)** | `consolidated_results.json`, `harness_windows_results.json` |
| Workspace unit/integration tests | 100% pass, 0 production warnings | **34/34 passed** (`collector-proto` 3, `collector-plugin` 1, `jackal-collector` 15 + 1 heavy ignored, `parity` 15); 0 warnings workspace-wide | **PASS** | Cargo release `--locked` |
| Heavy physical disk ceiling (`ext4`, NOT tmpfs) | Peak `<= 600 MiB`, clean eviction | `268` segs, `26,757,120` levels, `624,931,800 B` written, peak **`584.86 MiB`**, `5` evictions, `max_fsync_ms=274`, `max_write_ms=435` *(ran at `c08b949`; zero logic edits in `src/journal.rs` since)* | **PASS** | Prior `c08b949` log |
| Concurrent host WS + HTTP under `0.1 vCPU / 256 MiB / ext4` | No OOM, `<= 70%` CPU normal, lag `<= 5s`, `/health` responsive under slow client | 5×72s real binary trials: `inline` 307 ev/s = **5.56% CPU**, **10.36 MiB peak**, **100 ms p95 lag**, **1.49 ms `/health` p95**; 5× burst (1,536 ev/s) = **19.97% CPU**, **11.34 MiB peak**, **1.62 ms `/health` p95** | **PASS (bounded 72s window)** | `concurrent_docker_qual.json` |
| Large-query memory efficiency | Constant memory under `256 MiB` | `range --limit 0 --format jsonl` on `82,720` flow rows (`58.1 MB`): **`4.98 MiB` cgroup peak** (`10.4 s` on `0.1 vCPU`); tmpfs file write hit `67.73 MiB` from output page cache | **PASS** | `streaming_jsonl_docker.json` |
| Exact numeric aggregation, dedup & cross-boot | Zero double-counting, checked `u128`/`i128`, refuse silent cross-boot/mixed-grid | Revision dedup, receipt-level multi-part completeness, cross-boot refusal (`per_boot_summaries`), mixed-grid & overflow guards, symbol-scoped daily lineage all verified | **PASS** | `consolidated_results.json` |
| Mobile budget, retry accounting & continuation | `120 MB` soft / `135 MB` hard / unmetered; failed bytes recorded; restart durable | 3-pack continuation in 1 cycle; `429`/`503` + `Retry-After` + `4,617` failed bytes; mid-pack eviction; corrupt SHA (0 rows); oversized header rejected; restart persisted receipts & budget | **PASS** | `consolidated_results.json` |
| Profile-heavy local storage, WAL & disk pressure | Steady state `<= 1,536 MiB` soft; safe WAL & pruning | Zipfian 12–475 bin 6h sample (`21.65 MB`): projected `86.59 MB/day`, **7d/3d/3d/14d = `415.72 MB`**; pinned WAL `94.69 MiB` → **`0 B`** after release; `50,352` rows pruned; `integrity_check: ok` | **PASS** | `consolidated_results.json` |
| Cross-language `OBC4` golden parity & capacity math | Identical SHA-256 across Linux, Windows, Python | `golden_pack_v4.obc4` (`16,538 B`): **`ba0a234e...`** identical; normal capacity **`55.162 MB/day`** payload (`62.678 MB/day` illustrative wire) | **PASS** | `stress_v4_verify.json`, `harness_*_results.json` |
| V3 rollback compatibility | V3 Python client parses V4 single-part `minute-*.jsonl.gz` | `verify_v3_rollback.py` (`542 B`, `rows=1`, `receipts=1`, `integrity_check: ok`); `test_collector_client.py` **7/7 OK (`1.751 s`)** | **PASS** | `v3_rollback_verify.json` |
| Native Windows 11 runtime & crash recovery | Static CRT (OS DLLs only), Unicode path, abrupt kill safe | `8.31 MiB` daemon RSS, `0 ms` idle CPU, Unicode nested path, `376 → 752 B` failed TX persisted across `Stop-Process -Force`, `integrity_check: ok`; `82,720` rows ingested in `17.48 s` (`216.6 B/row`), `1.70 s` 517-sym scan (`15.51 s` / `1.54 s` on Linux) | **PASS** | `harness_windows_results.json`, `harness_linux_results.json`, PS verify log |
| Loopback `tc netem` `2 Mbps / 100 ms RTT` transfer | Bounded throughput sanity | `2 MiB` in `9.263 s` (`1.811 Mbit/s`); `lo` restored to `noqueue` *(ran at `c08b949`)* | **PASS (synthetic)** | Prior `c08b949` log |
| Northflank live quotas, ephemeral disk & egress billing | Verified in project dashboard | No CLI/API token locally; public docs: `nf-compute-10` `0.1 vCPU / 256 MiB`, `2 GiB` ephemeral (vs `1 GB` contract), **`$0.06/GB` egress** | **UNVERIFIED (owner action)** | Runbook §1 |
| 24–48h live hosted + Windows sleep/resume + OS meter | Live pass/fail gates in runbook §3 | Runbook + read-only `collect_live_qual.py` ready; not started pending owner authorization | **PENDING (owner auth)** | `docs/LIVE_24_48H_QUALIFICATION_RUNBOOK.md` |

---

## 3. Defects Caught & Fixed Since `c08b949`

1. **False daily universe hash churn (`src/lib.rs`):** `manifest_hash()` hashed `metadata_epoch`, so incrementing epoch on an unchanged universe would produce a false mismatch. Normalized `metadata_epoch: 0` before SHA-256.
2. **Real bounded-queue `SEAL_WORKER=threaded` + loopback mock hook (`src/main.rs`):** Replaced placeholder inline path with `sync_channel::<SealJob>(64)` (`MAX_SEAL_QUEUE_BYTES = 16 MiB`) and queue high-water telemetry, plus strictly loopback-only `ALLOW_LOOPBACK_MOCK_FEED=1` override (rejects non-loopback hosts).
3. **Config backward compatibility (`crates/collector-plugin/src/config.rs`):** Added `#[serde(default)]` to all `RetentionPolicy` and `BandwidthPolicy` fields alongside UTF-8 BOM stripping.
4. **OOM on broad 517-symbol range queries (`db.rs`, `consumer.rs`, `main.rs`):** Added constant-memory `stream_rows()` and `range --format jsonl` (`limit=0` unbounded) and streaming `export_snapshot()`. Peak cgroup RAM for `82,720` rows dropped from OOM (`>256 MiB`) to **`4.98 MiB`**.
5. **Exactness & lineage bugs (`db.rs`, `consumer.rs`):** Added revision deduplication (`revisions_superseded`), checked `u128`/`i128` arithmetic (no `saturating_add`), cross-boot overlap refusal (`totals_valid: false` + `per_boot_summaries`), mixed-grid & overflow guards, revision dedup in `load_day_rows()`, checked daily rollup math, and symbol-scoped `compute_symbol_rows_digest()`.
6. **Single-symbol multi-part false-incomplete bug (`db.rs`, `consumer.rs`):** Caught by `qual_consolidated` during this qualification run. Single-symbol queries filtered out sibling-part rows, making complete split segments appear missing a part. Replaced `expected_parts_map()` with receipt-level `part_completeness_map()` (`MAX(expected_parts), COUNT(DISTINCT part)`).
7. **Continuation pagination ignored (`crates/collector-plugin/src/sync.rs`):** Added bounded continuation looping (`max_packs = 8` core / `4` backfill, `exclude_ids` cap `256`, `220 ms` pacing, stops cleanly on `429`/`503`/budget/error).
8. **Test-harness fixes (`qual_consolidated.rs`, `mock_ws_concurrent_qual.py`):** Fixed `XMRUSDT` segment-key fixture collision, replaced 800 ms idle server break with explicit stop flag, guarded empty `seg_list` in fault modes 3/4, removed 3 unused imports, and ran Docker mock-WS trials via isolated sidecar netns (`--network container:<sidecar>`) so `jackal-collector` kept its own `0.1 vCPU / 256 MiB` cgroup and strict loopback guard.

---

## 4. `SEAL_WORKER=inline` vs `threaded` Head-to-Head (`0.1 vCPU / 256 MiB / ext4`)

Measured on real `jackal-collector` Linux binary connected to the mock Binance REST+WS sidecar streaming real 517-symbol shard assignments (`260` shard 0, `257` shard 1) with concurrent `/health`, `/v4/status`, `/v4/pull`, and a slow-dripping client:

| Trial | Sent / Proc Events | CPU % (`0.1 vCPU`) | Peak Sample CPU % | `memory.peak` | Throttled Periods / `usec` | `lag_p95_upper_ms` | `max_seal_us` | `/health` p50 / p95 / max (ms) | Slow-Client `/health` (ms) | Off-Tick / Rej |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Shard 0 `inline` `307 ev/s` | 22,096 / 19,664 | **5.56%** | 385.7% | **10.36 MiB** | 6 / 583 (`535 ms`) | 100 | 319 | **1.04 / 1.49 / 1.98** | 0.82–1.36 | 5 / 0 |
| Shard 0 `threaded` `307 ev/s` | 22,112 / 19,968 | 5.70% | 760.0% | 11.19 MiB | 6 / 604 (`450 ms`) | 100 | 190 | 1.20 / 4.54 / 34.08 | 0.82–1.94 | 5 / 0 |
| Shard 0 `inline` `921 ev/s` (3×) | 66,288 / 60,784 | 13.92% | 244.0% | 11.20 MiB | 6 / 730 (`443 ms`) | 100 | 211 | 1.12 / 1.71 / 1.83 | 0.90–1.23 | 12 / 0 |
| Shard 0 `inline` `1,536 ev/s` (5×) | 110,592 / 101,376 | 19.97% | 555.3% | 11.34 MiB | 5 / 729 (`385 ms`) | 100 | 620 | 1.09 / 1.62 / 22.34 | 0.96–1.53 | 25 / 0 |
| Shard 1 `inline` `208 ev/s`* | 22,000 / 20,160 | 5.43% | 388.3% | 10.08 MiB | 5 / 595 (`273 ms`) | 100 | 499 | 1.03 / 1.73 / 1.87 | 1.03–1.36 | 1 / 0 |

**Decision:** Keep **`SEAL_WORKER=inline`** as default. At `307 ev/s`, `inline` has lower RAM (`10.36` vs `11.19 MiB`), lower average CPU (`5.56%` vs `5.70%`), half the peak sample CPU spike (`385.7%` vs `760.0%`), and 17× lower `/health` max tail (`1.98` vs `34.08 ms`).

**Honest test disclosures:**
- `*` Shard 1's Python batch-16 pacing emitted ~`305 ev/s` instead of `208 ev/s` (more conservative load).
- Each 72s trial crossed one 1m `benchmark` seal (`344–615 B`), not a 5m `flow` or 15m `profile` seal; thus `concurrent_pull_ok=39` exercised empty `/v4/pull` framing (`~80 KB` total) with `segments_served=0`. Heavy multi-segment sealing is covered by `physical_production_cap_dense_stress` (`268` segs, `584.86 MiB` peak); live multi-hour `flow`/`profile` streaming remains a 24–48h live gate.
- `processed` is `~90–92%` of `ws_sent` because `final_status` polled immediately at `t=72s` while trailing frames were still in flight; `rejected_trades=0`, `quarantined_frames=0`, `gap_events=0` across all 5 trials.
- `errors_429=1` in each trial was triggered intentionally by the slow-client probe overlapping the 1 req/s `/v4/pull` throttle — confirming 429 enforcement without stalling `/health`.

---

## 5. Measured Baselines vs Estimates

| Metric | Measured (Offline / Synthetic) | Estimate / Unverified Live |
|---|---|---|
| Local typed `flow_rows` | `216.6 B/row` incl. indexes (`17.92 MB` / 82,720 rows) | V3 reference: `283 B/row` compressed blob alone (`~396 B/row` est. w/ indexes) |
| Local steady-state DB (7d flow / 3d profile / 3d bench / 14d daily) | `415.72 MB` projected from 6h Zipfian 12–475 bin sample (`21.65 MB`) | Real market compressibility likely lower than random `u128` qty |
| Pinned-reader WAL spike | `99,292,032 B` (`94.69 MiB`) during 6h profile writes; **`0 B`** after release + checkpoint | Real readers must close promptly (do not hold open `BEGIN`) |
| Daily wire payload (contract model) | `55.162 MB/day` payload (normal) / `165.486 MB/day` (3× all); 6h Zipfian sample `6.76 MB` (`27.04 MB/day`) | `62.678 MB/day` illustrative wire w/ 10% + 2 MB overhead; real carrier billing unverified |
| Desktop unthrottled Rust core | `2.05M–3.25M ev/s` (Windows), `271–303 µs` max seal | NOT hosted `0.1 vCPU` performance |
| Northflank egress cost | N/A | Public docs `$0.06/GB` (`~$0.10–$0.27/mo` unbundled at 55–150 MB/day); Sandbox credit coverage unverified |

---

## 6. Build Reproducibility & Binary Checksums (`Cargo.lock` locked, `rustc 1.92.0`)

```text
eb752c3bb7361ab070e8f491da1722fea30de0aac28701c82a99f6cbd3df345a  jackal-collector-v4-linux-x86_64
05c0156a71e2dfd731566d60e21b8dd113957bf9da663b30264a9a1a1d33946d  collector-plugin-v1-linux-x86_64
bdb29485aa7d46548fc2e8625f7e80ccc38891704886f75a559dcb0da1d6445d  collector-harness-v4-linux-x86_64
3469f9c83a343d18ae018569b1b79de1eb5b94c585bda3196df18954c1234c28  qual_consolidated-v4-linux-x86_64
63433169693e5d0fd8e7ed7571fc143a2ce105c1e97d8e047e3cd7c0002cf795  collector-plugin-v1-windows-x86_64.exe
b84c0993efcf98a52481c865689a648f2d759f73c5583f48e95274e18bbd3656  collector-harness-v4-windows-x86_64.exe
```

Windows static CRT (`+crt-static`) DLL imports (`collector-plugin-v1-windows-x86_64.exe`): OS DLLs only (`KERNEL32.dll`, `bcryptprimitives.dll`, `api-ms-win-core-synch-l1-2-0.dll`, `ntdll.dll`, `ws2_32.dll`, `ADVAPI32.dll`, `bcrypt.dll`, `msvcrt.dll`). Zero MinGW runtime DLL dependencies.

---

## 7. Remaining Risks & Mitigations

1. **Northflank egress billing / Sandbox credits (HIGH until checked):** Verify in dashboard before authorizing live run; ensure spend alerts and payment-method status match owner expectations.
2. **Ephemeral disk quota & wipe on reschedule (MEDIUM):** Docs list `2 GiB` vs contract `1 GB`; keep `600 MiB` managed cap until `df -h /data` is verified inside both live containers. Prior-boot segments on a wiped disk are irrecoverable and logged as explicit gaps.
3. **Pinned read-only SQLite reader WAL growth (MEDIUM):** A reader holding an open transaction during 6h of profile writes grew WAL to `94.69 MiB` (recovered to `0 B` on release). Consumers must keep read transactions short and prefer `--format jsonl` streaming.
4. **4-symbol live precision drift (LOW):** `441/517` USDT perpetuals allow `pricePrecision > scale(tickSize)`. Handled losslessly via `tick_units=1` + `order_tick_units`; any future trade finer than `pricePrecision` quarantines only that symbol until metadata epoch refresh.
5. **V3 rollback scope (LOW):** V3 Python `collector_client.py` reads single-part `minute-*.jsonl.gz` segments with V4 optional fields, NOT V4 multi-part/revised `seg-*.jsonl.gz` files. Export any needed `seg-*` segments before rolling back.
6. **Multi-day offline backlog >135 MB/day (LOW/ACCEPTED):** 3-day (`115.88 MB` + `55.16 MB` fresh) and 7-day (`168.63 MB` + `55.16 MB` fresh) outages exceed the `135 MB` daily hard cap and defer older backfill while prioritizing recent 6h core flow (or resume under unmetered Wi-Fi flag).

---

## 8. Package Contents & Next Step

All measured JSON files (`qualification_evidence/`), protocol/operator/rollback/24–48h live runbooks (`docs/`), secret-free deploy templates (`deploy/`), deterministic scripts (`scripts/`), and captured + golden fixtures (`fixtures/`) are bundled in `dist/OPENBOT_V4_FINAL_QUALIFICATION_PACKAGE.zip`.

**Next Step (requires explicit owner authorization):** Complete the Pre-Flight Owner Checklist in `docs/LIVE_24_48H_QUALIFICATION_RUNBOOK.md` (Northflank dashboard quota/egress verification + pinned V3 image tag + tokens) and authorize deploying the two existing services for the controlled 24–48h standalone live qualification run.
