# Offline verification — 21 December 2026

Rust 1.92.0, pinned Cargo.lock. Release tests executed locally (not on
Northflank): 15 passed, 0 failed. Python reference fixture contains eight
minute rows; Rust output matched the rows and recorded reference counters
exactly. Local release HTTP smoke passed (health, unauthorized 403, authorized
status CLI, opt-in idle phase); local inspector smoke passed
(CVD, VWAP fraction, POC/VA, footprint and partial-quality preservation).
No live Binance/Basis calls, no orders, no GitHub Actions or Northflank
resources created for these tests.

Synthetic core-only comparison (same 520 synthetic symbols, hash shards
264/256, 400 trade events per symbol, 208,000 total, exact 50 occupied prices
per symbol). Both implementations aggregate and seal a minute and check
totals. Both receive already parsed fields; no TLS/WebSocket/network/JSON
decoding/compression included. Three alternating local runs, not constrained
by a Northflank cgroup:

| Language | Seconds (runs) | Median seconds |
| --- | --- | ---: |
| Python qualification | 0.8320, 0.6083, 0.6692 | 0.6692 |
| Rust release | 0.02340, 0.02098, 0.02719 | 0.02340 |

About 28.6x faster for this synthetic core workload, not an end-to-end
performance guarantee. Rust release collector executable approximately
4.3 MiB on this Linux x86-64 build; this is binary size, not RAM use.

Dockerfile supplied, but no Docker daemon is available locally; container
build and actual Binance stream connection remain to be verified on the
approved host. CPU/RAM, peak activity, storage retention over time, data
reconciliation, restart/archival recovery, and billing remain open mandatory
gates. Production routing explicitly disabled. This is a reusable
production-intended collector core and bounded host qualification harness,
not a completed authoritative production data service.
