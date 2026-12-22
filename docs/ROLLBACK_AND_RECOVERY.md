# Rollback & Recovery Procedures — V4 / Plugin V1

## 1. Hosted Collector Rollback (V4 → V3)
- Keep V3 commit `98c7205f1016232131717cfe46379925a683e874` container image tag pinned before deploying V4.
- **Trigger conditions:** OOM restart loop, sustained CPU >85% of 0.1 vCPU, CFS throttling causing core lag >5s p99, unexpected disk growth breaching 600 MiB ceiling, conservation errors, or unexpected egress billing.
- **Rollback steps:**
  1. Restore the pinned V3 container image tag on both Northflank services (keeping identical `SHARD`, `DATA_DIR=/data`, `STATUS_TOKEN`, `DATA_TOKEN`).
  2. Expect an ephemeral restart gap if containers reschedule (explicitly disclose missing window; never fabricate zero bars).
  3. **Compatibility note:** V4 uses V3-compatible `minute-...` filenames for single-part segments and stores identical `.jsonl.gz` record shape (`#[serde(default)]` extra fields). V4 split/revised `seg-...` files are ignored safely by V3's strict filename parser; export any needed `seg-...` segments before rolling back if prior-boot data must be preserved.
  4. Verify `/health` (`200`) and `/status` (`schema: "jackal-rust-capacity-v3"`).

## 2. Local Plugin Rollback / Stop
- Stop task cleanly: `Stop-ScheduledTask -TaskName "OpenBot-CollectorPlugin-V1"` (or `Ctrl-C`). SQLite WAL (`synchronous = FULL`) preserves every committed segment.
- Disable autostart: `Unregister-ScheduledTask -TaskName "OpenBot-CollectorPlugin-V1" -Confirm:$false`.
- **Legacy isolation:** `collector_v4.sqlite3` is completely independent of `jackal_market_v3.sqlite3`, `market_cache_v2.sqlite`, and OpenBot research leases. Disabling Plugin V1 leaves V3 completely untouched.

## 3. Abnormal Crash & Recovery Drills
- **Host SIGKILL during seal/rename:** On restart, `Journal::new_with_lane` removes orphan `minute-*.tmp` and `seg-*.tmp` files, keeps all atomically renamed valid `.jsonl.gz` files across ALL retained boots on disk, and rebuilds the in-memory catalog index.
- **Host container reschedule (ephemeral disk wiped):** Prior-boot segments on wiped ephemeral disk are **irrecoverable**. Plugin records explicit `boot_seam` / `evicted_host` / `server_unavailable` gaps and resumes ingesting new segments without silently mixing boots.
- **Plugin crash / power loss mid-commit:** OS automatically releases `.writer.lock`; SQLite WAL rolls back any uncommitted segment transaction atomically; committed segments remain intact with matching receipts; next sync re-fetches only missing windows.
- **Plugin DB corruption (`integrity_check != ok`):** Move corrupted `collector_v4.sqlite3*` aside for forensics, start fresh `collector_v4.sqlite3`, and rely on host retained windows (up to 7d flow / 48h profile / 24h benchmark) plus any previously exported immutable snapshots. Never delete OpenBot research artifacts or native candle caches.
- **Disk ceiling / low free space:** Run `collector-plugin.exe --config plugin.config.json prune`. Prune-before-write automatically deletes lowest-value oldest data (`focus → benchmark → profile → flow → daily`), logs `retention_events` and `expired_local` gaps, and checkpoints WAL without locking out recovery.
- **Clock jump:** If system wall clock moves backward >60s or forward >30d relative to `last_trusted_wall_ms`, age-based pruning halts automatically (`meta.clock_jump_detected`) until clock is corrected and verified.
