# Collector v2 offline verification — 21 December 2026

Parent collector-rust-v1 commit 6c468c7debddbad6e24d88487f1bd31cd59845e8.
The two actual v1 shards halted on an unqualified "precision loss" error;
the exact original field/value was not captured. No assertion that quantity
precision was the sole cause. V2 widens exact quantity units and reports and
isolates known-symbol numeric data faults, without rounding.

## Actual local results (Rust 1.92.0 / locked dependencies / release)

- Routine suite: 21 passed, zero failures; one heavy test explicitly excluded
  from routine builds then run separately: 1 passed, zero failures.
- Release build passed; local HTTP smoke: health 200, unauthenticated status
  403, authenticated CLI status idle and production_routable false, v2 schema.
- 520-symbol, 208,000 event synthetic core parity and eight saved Python
  reference rows passed. Numeric tests cover 16-place exact quantities,
  larger-than-u64 quantities, excessive precision, rejected price, isolated
  symbol fault, unaffected symbol continuity, bounded diagnostic, wrong
  market, global capacity and no truncation.
- Storage: gzip round trip, age/cap eviction, orphan temp cleanup, exclusive
  lock, conflict preservation, unrelated file preservation/accounting,
  impossible free floor, bounded writer and failed temporary file cleanup.
- 24h simulated one-shard workload (260 symbols, 1,440 minute segments,
  374,400 rows, 4,492,800 footprint levels): 129,149,546 compressed bytes
  written cumulatively, peak retained 7,271,346 bytes under 8 MiB test cap,
  1,359 oldest-first evictions, 81 segments retained, 21,060 retained rows
  decoded and checked for conservation; maximum observed write 45 ms;
  elapsed 2,994 ms. Age sweep subsequently removed all expired segments.
- Actual 600 MiB cap dense workload: 268 segments, 99,840 occupied levels
  per segment, 26,757,120 total levels, 624,931,800 compressed bytes actually
  written, peak 613,273,868 retained bytes (584.86 MiB); 263 retained
  segments, 5 capacity evictions, no leftover temp file at any committed
  segment boundary; newest 260 rows decoded and checked by inspector
  conservation; maximum observed write 89 ms, elapsed 11,512 ms.
  Test uses local RAM-backed tmpfs, not sparse files for this heavy run,
  not Northflank's disk, CPU quota, network or storage accounting.
  Dense retained span is only 263 minutes (~4h23m); do not infer full
  24h retention under real peak activity.

No live Binance/Basis requests, orders, paid builds, cloud resource
additions or Northflank configuration changes were made. Previous v1
reference benchmark (28.6x Rust core speedup) is not an end-to-end claim.
No Docker build was performed here. The original user environment's
ephemeral disk behavior, actual billing, crash recovery across container
replacement, live reconciliation, readback integration, throughput and
long-duration reliability are unverified. Production routing false.
