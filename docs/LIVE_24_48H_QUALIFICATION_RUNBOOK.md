# Controlled 24–48h Standalone Live Qualification Runbook

**Authorization Status:** **DO NOT EXECUTE hosted changes until explicitly authorized by the owner.**  
**Scope:** Two existing free Northflank services (`nf-compute-10`: `0.1 vCPU`, `256 MiB RAM`, ephemeral disk) + standalone Windows `collector-plugin.exe` (`collector_v4.sqlite3`). Zero OpenBot integration, zero production DB changes, zero paid infrastructure, zero optional feeds (`focus_enabled: false`).

## 1. Pre-Flight Owner Checklist (Mandatory Before Changing Hosted Services)
1. **Northflank dashboard verification:**
   - Record mounted ephemeral disk size (`df -h /data` — public docs list `2 GiB` vs contract `1 GB`).
   - Record actual container `memory.max` (`256 MiB` expected) and `cpu.max` (`10000 100000` expected).
   - Check billing ledger, spend alerts, payment method status, and whether Sandbox credit absorbs egress (**`$0.06/GB`** standard rate ≈ `$0.10–$0.27/mo` unbundled at `55–150 MB/day`).
2. **Rollback readiness:**
   - Record currently deployed V3 image digest / tag for both services (`commit 98c7205f1016232131717cfe46379925a683e874`).
   - Verify CI/CD auto-deploy is **OFF** on both services.
   - Verify V3 Python client rollback test passed against V4 single-part `minute-*.jsonl.gz` segments (included in qualification bundle).
3. **Secrets & config (never committed, never pasted in chat):**
   - Separate `STATUS_TOKEN` and `DATA_TOKEN` (`>=32` chars each) stored in Northflank secret env & Windows user environment.
   - `plugin.config.json` copied from `deploy/plugin.config.template.json` with HTTPS origins only (`allow_insecure_loopback: false`).

## 2. Controlled Rollout (Only After Authorization)
1. Deploy `jackal-collector-v4` (`Dockerfile`, commit SHA recorded in `dist/SHA256SUMS.txt`) to **Shard 0** and **Shard 1** with:
   - `ENABLE_LOAD_TEST=1`, `ENABLE_CONTINUOUS=0`, exact matching 24h UTC `TEST_START_UTC`/`TEST_END_UTC` (for a 48h window, set `ENABLE_LOAD_TEST=0`, `ENABLE_CONTINUOUS=1`, and an explicit 48h UTC window — check `Settings::from_env()` before deploying).
   - `SEAL_WORKER=inline` (switch to `threaded` only if `max_write_ms` causes WebSocket stall).
   - `ENABLE_DATA_API=1`, `DATA_DIR=/data`, `PORT=8080`.
2. Confirm `/health` (`200`), `/v4/status` (`schema: "jackal-data-v4"`, `shard0=260`, `shard1=257`, `production_routable: false`, identical `universe_sha256`).
3. Start Windows plugin standalone:
   - `collector-plugin.exe --config C:\OpenBotCollectorV4\plugin.config.json sync-once`
   - Register per-user scheduled task (`deploy\register_windows_task.ps1 -Apply`) or run `daemon` during qualification.
4. Start read-only observer script (separate terminal, never modifies DB or services):
   - `python scripts\collect_live_qual.py --plugin-db C:\OpenBotCollectorV4\data\collector_v4.sqlite3 --hours 24 --interval-s 60 --out live_qual_24h.jsonl --summary-out live_qual_summary.json`
5. Mid-window manual drill (once during qualification): put Windows PC to sleep for 30–60 minutes, wake it, and confirm automatic task resume, gap backfill (`latest-first`), zero duplicate rows, and accurate `bandwidth_journal` count vs Windows `Get-NetAdapterStatistics` / mobile-hotspot meter.

## 3. Pass / Fail Gates (Evaluated Against Approved Blueprint)
| Metric | Gate Target | Immediate Stop / Rollback Trigger |
|---|---|---|
| Host CPU (p95, 1m samples) | `<= 70%` of `0.1 vCPU` | Sustained `> 85%` causing lag breach |
| Host RAM peak | `<= 80%` of verified `memory.max` (`~204 MiB` at `256 MiB`) | Any OOMKill or restart loop |
| Host CFS throttling | Logged & explained; core lag preserved | Lag p99 `> 5s` sustained |
| Managed disk | `<= 600 MiB` + `>= 150 MiB` free | Headroom exhaustion / write halt |
| Four symbols (`AGT/BR/Q/币安人生`) | `0` false quarantines; `off_order_tick_trades` exact | Unexpected quarantine on valid `pricePrecision` |
| Rolling 24h mobile-data | `<= 150 MB` OS-measured (`120` soft / `135` hard app) | Unexpected egress bill or cap breach |
| Local plugin RSS / CPU | `<= 50 MiB` p95 (`<= 128 MiB` peak); active `< 5%` | Unbounded growth or pinned WAL explosion |
| Local freshness | `<= 90s` p95 sealed visibility on normal network | Stuck cursor or repeated failed cycles |
| DB integrity after sleep/restart | `PRAGMA integrity_check == "ok"` | Any corruption or digest conflict |

## 4. Rollback Trigger Execution
See `docs/ROLLBACK_AND_RECOVERY.md` — redeploy pinned V3 image tag on both services, stop scheduled task (`Stop-ScheduledTask`), preserve `collector_v4.sqlite3*` and `live_qual_24h.jsonl` for forensic review.
