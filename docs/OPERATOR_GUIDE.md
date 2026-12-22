# Hosted Collector V4 & Local Rust Plugin V1 — Operator Guide

## Architecture Overview
- **Hosted Collector V4 (`jackal-collector`)**: two existing free Northflank Sandbox services (`nf-compute-10`: `0.1 vCPU`, `256 MiB RAM`, ephemeral disk).
  - Shard 0: 260 symbols (incl. `ETHUSDT`, `AGTUSDT`, `BRUSDT`)
  - Shard 1: 257 symbols (incl. `BTCUSDT`, `QUSDT`, `币安人生USDT`)
  - Lanes: `flow` (5m / 75 MiB / 7d), `profile` (15m adaptive / 345 MiB / 48h), `benchmark` (1m / 120 MiB / 24h), `focus` (1m optional / 60 MiB / 4h). Total managed ceiling: **600 MiB**, free-space floor: **150 MiB**.
  - Serves legacy `/v1/*` AND new `/v4/status` + `/v4/pull` (`OBC4` v1 framed streaming of original immutable gzip segments, zero recompression, multi-boot retention discovery).
  - No LLM, no hosted analytical query engine, no order/account APIs, `production_routable: false`.
- **Local Rust Plugin V1 (`collector-plugin.exe`)**: single standalone Windows executable (zero Python/LLM/OpenBot dependency).
  - Independent SQLite database (`collector_v4.sqlite3`, WAL + `FULL` sync + single-writer lock).
  - Typed scalar `flow_rows` (exact lossless `INTEGER`/minimal-BE-`BLOB` for `u64`/`u128`) + delta-ULEB128+zlib compact `profile_rows`.
  - Interval-based `gaps` and `coverage_intervals` ledger (replaces `MAX(id)` cursor).
  - Persistent rolling 24h `bandwidth_journal` (includes retries, HTTP headers, failed transfers): provisional **120 MB soft / 135 MB hard** vs **150 MB** mobile-data target (configurable `unmetered_catchup_enabled` override).
  - Default local retention: `flow 7d`, `profile 3d`, `benchmark 3d`, `focus 1d`, `daily 14d`, `metadata 30d` (all capped `<=30d`). Disk budget: `1.5 GiB` soft / `2.0 GiB` hard + `256 MiB` free floor; prune-before-write eliminates V3 `open_db()` ceiling deadlock.

## Prerequisites Before Deployment (Not Yet Verified Remotely)
1. Confirm actual Northflank project quotas in the dashboard: mounted ephemeral disk (`df -h` — docs state 2 GiB vs contract 1 GB), cgroup RAM (`memory.max`), and CPU (`cpu.max`).
2. Confirm Northflank billing ledger & card status: public pricing lists **`$0.06/GB` egress** (ingress free). Verify whether Sandbox credits cover ~1.65–4.5 GB/month egress or require spend alerts/caps.
3. Verify real carrier/OS mobile-hotspot byte consumption vs the plugin's `bandwidth_journal` over 24–48h.
4. Keep V3 production image tags pinned for rollback; do NOT enable auto-deploy CI/CD; do NOT touch `jackal_market_v3.sqlite3`, `market_cache_v2.sqlite`, or `active_research.lease.json`.

## Reproducible Builds
- **Linux hosted binary:** `docker build -t jackal-collector-v4:0.4.0 .` (from repo root; runs full `--workspace --release` test suite before copying `/app/jackal-collector`).
- **Windows standalone executable:** `docker build -f Dockerfile.win-cross -t jackal-plugin-win:0.1.0 .` (builds statically linked `x86_64-pc-windows-gnu` `collector-plugin.exe` and `collector-harness.exe`).

## Hosted Environment Variables
See [northflank.env.template](file:///C:/Users/User/OpenBot/Agents/agent-8ed28fb2-79ca-4af6-8e31-667ed0767e98/jackal_v4_work/deploy/northflank.env.template) (no secrets).
- Start with `ENABLE_LOAD_TEST=1`, `ENABLE_CONTINUOUS=0`, exact matching 24h UTC `TEST_START_UTC`/`TEST_END_UTC` on both shards.
- After G2 hosted pass, switch to `ENABLE_CONTINUOUS=1`, `ENABLE_LOAD_TEST=0` with owner-approved `<=30d` UTC lease.
- Use separate `STATUS_TOKEN` and `DATA_TOKEN` (`>=32` chars each).

## Local Plugin Setup & CLI
1. Copy `deploy/plugin.config.template.json` to `C:\OpenBotCollectorV4\plugin.config.json` and fill in real HTTPS shard origins.
2. Store secrets in user environment (or OS credential manager wrapper — never inside config JSON):
   - `OPENBOT_V4_SHARD0_DATA_TOKEN`
   - `OPENBOT_V4_SHARD1_DATA_TOKEN`
3. Test one cycle: `collector-plugin.exe --config plugin.config.json sync-once`
4. Inspect status: `collector-plugin.exe --config plugin.config.json status --integrity`
5. Register logon task (dry run first): `powershell -File deploy\register_windows_task.ps1` (pass `-Apply` when ready).
6. Read-only consumer commands:
   - `collector-plugin.exe --db collector_v4.sqlite3 coverage --lane flow --start-ms <S> --end-ms <E> --symbol BTCUSDT`
   - `collector-plugin.exe --db collector_v4.sqlite3 range --lane profile --symbol MEMEUSDT --start-ms <S> --end-ms <E> --levels`
   - `collector-plugin.exe --db collector_v4.sqlite3 export-snapshot --lane flow --start-ms <S> --end-ms <E> --out frozen_t0.jsonl.gz`

## Key Monitoring Checks (`/v4/status`)
- `host_state`: `normal` (healthy), `constrained` (backfill paused), `degraded` (focus shed; inspect memory/disk/drops), `recovery`.
- `events.rejected_trades` / `quarantine_records`: genuine excess-precision or malformed frames (normal Binance `pricePrecision` off-order-tick prints appear under `events.off_order_tick_trades`, NOT quarantined).
- `cgroup_cpu.nr_throttled` & `throttled_usec`: real Northflank CFS throttling.
- `api.evicted_mid_pack`, `api.errors_429`, `api.errors_503`, `api.stream_timeouts`.
- `journal.lanes.<lane>.oldest_evicted_through_ms` and `prior_boot_segments`.
