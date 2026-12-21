# Jackal Rust collector — production-intended core; qualification only

Isolated branch. No network acquisition by default. No order/account APIs,
trading API keys, Basis dependency, or automated cloud provisioning. Python
`collector-qualification-v1` remains the reference branch. Rust is used only
for hot-path ingestion, integer aggregation and bounded compressed segments;
Jackal remains the analytical reasoning agent.

## What is implemented

- Discover trading USDT-quoted/margined USD-M perpetuals. Stable two-shard
  assignment with universe and shard digests, including non-ASCII symbols.
  Compare the same Rust universe digest on both services; hash formats differ
  from Python. No assumption that hash sharding balances actual activity.
- One multiplexed async WebSocket per service, TLS, bounded frames, sequence
  gaps/duplicates/late windows, reconnects and planned refresh, no proxy/IP
  rotation. Explicit halt for access/rate-limit status. Absolute deadline
  and explicit opt-in. No automatic REST backfill in this qualification run.
- Exchange tick-aligned integer prices and quantities, checked 128-bit
  accumulation, exact buy/sell volume, quote numerator, minute-level OHLC,
  footprint by price, aggregate IDs and counts. No coarsening when a safety
  ceiling is reached. A quiet symbol is not automatically a zero-volume bar.
- Compact gzip JSONL closed-minute segment journal, batched buffered writes,
  storage ceiling, age retention. No individual raw-trade storage. Each row is
  compatible with the Python reference on the retained schema/units.
- Local `inspect` command validates row conservation and computes observed
  cumulative delta, exact VWAP fraction, 70% value area and POC, VAH, VAL,
  occupied-bin footprint, price progress and high/low executed-flow facts.
  Value area expands through adjacent occupied prices; ties choose lower
  price. It is one explicit convention, not a universal vendor match.
- Read-only bearer-protected status with resource and sequence metrics; small
  periodic logs; public health only. No public segment-download endpoint.
- Supporting flow facts are not confirmed absorption/exhaustion. Liquidation
  acquisition, on-demand depth, durable archive/recovery and Jackal C01-C05
  bindings are **not included** in this host-capacity qualification gate.

Price/size units are scaled integers; divide by 10^price_scale and 10^qty_scale
respectively. Quote numerator is price_units × qty_units; VWAP fraction
numerator / denominator gives price units. CVD is window-relative, measured
only over observed bars. `observed_contiguous` is not reconciled, never use
it as a C05 execution boundary. Late-after-seal flags invalidate relevant
evidence. No inferred values for missing or unobserved minutes. The collector
is deliberately marked `production_routable: false`.

## Offline verification

Rust 1.92.0. Cargo.lock included. No live market calls are made by these tests.
```
cargo test --locked --release -- --nocapture
cargo build --locked --release
```
`fixtures/python_parity.json` was generated from the actual Python
qualification accumulator: eight expected minute rows and gap/duplicate
counters; Rust checks exact row equality from identical event operations.
Tests also cover 520 synthetic symbols, 208,000 events, exact decimals,
Unicode, gaps, incomplete windows, compression and retention, profile ties,
and conservation. No equivalence claim for all possible exchange behavior.
The synthetic core replay does not include real WebSocket/TLS latency or
Northflank throttling.

## Northflank (owner-controlled; check free-account billing first)

No new services, storage additions, plan upgrades, or paid resources.
Select branch `collector-rust-v1` and repository Dockerfile on the existing
two services. 1 replica, 0.1 shared vCPU, 256 MB, 1 GB ephemeral disk.
Build can download dependencies; check the free build/bandwidth allowances.
Disable unintended CI/CD rollouts while switching. Read status in Shell
or through existing HTTPS. Prefer private ingress, no new public port.

Use same UTC start/end, at most 24h apart. With no opt-in the container remains
idle. A platform restart before end is a new boot and an incomplete session.

| Variable | Collector 1 | Collector 2 |
| --- | --- | --- |
| ENABLE_LOAD_TEST | 1 | 1 |
| SHARD | 0 | 1 |
| SYMBOL_LIMIT | 0 | 0 |
| TEST_START_UTC | same UTC timestamp | same |
| TEST_END_UTC | same UTC timestamp <=24h later | same |
| STATUS_TOKEN | private random value | private random value |
| DATA_DIR | /data | /data |
| PORT | 8080 | 8080 |

No real tokens or dates are committed. A nonzero SYMBOL_LIMIT is a smoke-test
subset, never full-universe capacity evidence. For private local access from
a computer, use HTTP on loopback; for public endpoint use HTTPS and private
token. Status defaults to one request per second maximum.

Runtime stores `/data/qualification-rust/minute-*.jsonl.gz`.
The image contains only release collector, not Python or compiler.
To read status directly from Northflank Shell, using only the binary:
```sh
/app/jackal-collector --status
```
Alternatively read Northflank logs or use a trusted local computer against
the existing HTTPS endpoint. Do not install paid services
or make the data directory publicly writable. The local inspector binary
can evaluate copied segments after an approved transfer:
```sh
cargo run --locked --release --bin inspect -- BTCUSDT START_MS END_MS /path/to/minute-*.jsonl.gz
```

## Qualification gates

The same economic and operational limitations apply as for Python. 100000
active price bins / 5000 per symbol-minute / 210 MiB cgroup memory /
600 MiB rolling segment data / 150 MiB disk reserve are initial safety
ceilings, not promises of full capacity. Any limit hit, loss, unexpected ID
break, late frame, missing manifest or unresolved restart makes affected
evidence partial. Verify actual high-activity behavior, cgroup CPU usage
and throttling, memory/RSS, data conservation against closed exchange
candles and billing before claiming a capacity pass. Observe both
services, exact common universe membership and disjoint shards.
Elapsed age of retained segments, not just their count, determines useful
history. On test deadline collector stops but process remains available for
diagnostics; owner must pause the services afterward.

Ephemeral storage disappears when Northflank restarts a container. No free
host SLA or zero-cost guarantee is claimed. Durable storage and recovery,
measured 0.1-vCPU throughput, live transport, and seven-day operational
qualification are separate mandatory gates before any production routing.
