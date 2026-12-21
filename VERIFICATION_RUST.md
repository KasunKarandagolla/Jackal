# V3 local release qualification — 2026-12-21

Rust 1.92.0, pinned dependencies, Linux x86-64. Routine release suite:
28 passed, zero failed, one explicitly ignored heavy test then run
separately (1 passed). Python stdlib client: 7 passed, zero failed.
Total 36 test cases pass. Release build passed. The cross-language
wire check separately decoded an actual Rust-produced immutable gzip
segment via Python, SHA-256 verified and integer conservation checked:
BTC 15 observed minutes/contiguous-observed; ALT 14/partial. No live
Binance, Basis, Northflank API or paid build calls.

## Stress results

- 520 synthetic symbols, 208,000 aggregate events, original Python fixture
  parity, checked decimals, wrong market, late/gap/duplicate, isolated
  quarantine and memory cap tests retained from V2.
- Tiered 24h synthetic shard: 260 symbols, 1,440 simulated minutes,
  4,492,800 input price levels. 288 flow, 96 profile, 1,440 benchmark
  segments written; 1,393,152 bytes retained (~1.33 MiB), 1 benchmark
  age eviction (normal boundary), zero capacity evictions, zero profile
  drops, no pressure splits; 3,120 peak profile bins; 1.776 s local.
  Deliberately repetitive synthetic price grid; this is NOT a real market
  storage forecast or a like-for-like compression ratio vs V2.
- Dense high-diversity 15m shard: 260 symbols, 1,497,600 distinct input
  price-level records across minutes. 14 adaptive splits, ALL 1,497,600
  output price-level records retained over 15 non-overlapping fragments,
  zero profile drops, zero capacity evictions, 99,840 peak profile bins.
  10,815,179 bytes total retained (~10.31 MiB); 1.439 s local.
  If this extreme pattern persisted, retention would shorten and transfer
  grow; no claim that 48h fits. Benchmark and compact flow remained intact.
- Partition isolation: a sparse accounting-boundary fill in the 345 MiB
  profile lane forced eviction; benchmark lane retained all 15 minute
  records, zero benchmark capacity evictions.
- Actual 600 MiB journal ceiling physical byte-write test (underlying
  bounded journal primitive, not four concurrent lanes): 268 dense
  segments, 26,757,120 levels, 624,931,800 bytes written, 613,273,868 peak
  retained (584.86 MiB), 5 evictions, zero ceiling violations, newest
  260 records conservation checked. Max observed local write 131 ms,
  elapsed 13.556 s. The test filesystem was RAM-backed tmpfs; cloud
  shared CPU, ephemeral quota, disk latency and bandwidth not reproduced.
- API localhost test: unauthorized 403, authenticated manifest, catalog
  and exact digest/content download, malformed ID 400, unassigned focus
  rejected, valid focus accepted. Python tests verify checksums, duplicate
  conflict/rollback, missing/null observation, fragment merge and overlap
  rejection, manifest overlap rejection, daily aggregation and conservation.
- Rust-to-Python wire test: actual file digest
  4e2e33fdd85e5500bf152f8fe53966c2bed39887408e952e07c62af9dc2bb4c9
  (363 bytes; synthetic BTC + ALT profile). Routine unit fixture export
  is opt-in solely for testing, not a deployment action.

## Open mandatory gates

Actual Docker build, live Northflank CPU/memory/lag under collection plus
API synchronization, true storage growth and retention, live bandwidth and
billing, remote TLS/credentials, restart behavior, exchange reconciliation,
and actual Windows Jackal agent binding are unverified. Local tests do not
establish real market analytical effectiveness or authority. No new account
resources, no CI workflow, no production routing, no actual order access.
V2 continues unchanged. V3 final candidate contains all communication
interfaces and optional owner-bounded continuous lease; no additional
server version just to implement the planned client is required.
