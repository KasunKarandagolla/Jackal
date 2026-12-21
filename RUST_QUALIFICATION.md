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
- Exchange tick-aligned integer prices and independently scaled executed quantities (16 decimal places, exact u128), checked 128-bit
  accumulation, exact buy/sell volume, quote numerator, minute-level OHLC,
  footprint by price, aggregate IDs and counts. No coarsening when a safety
  ceiling is reached. A quiet symbol is not automatically a zero-volume bar.
- Compact gzip JSONL closed-minute segment journal, batched buffered writes,
  600 MiB storage ceiling including temporary writes and other regular files in the journal root; age retention, oldest-first capacity eviction, 150 MiB filesystem free-space target, exclusive writer lock, startup orphan cleanup, atomic final commits. No individual raw-trade storage. Row fields retain the scale metadata; production discovery uses a wider quantity scale. Never join rows of incompatible scales or manifests.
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
Select branch `collector-rust-v2` and repository Dockerfile on the existing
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

An isolated invalid price/quantity quarantines only that symbol for the boot. The first error includes its field, bounded input, ID and scale; subsequent frames are counted and ignored. Any such fault degrades qualification. Unknown stream schema, storage errors and global capacity errors still halt a shard. No automatic restart into a fresh test or fabricated completeness.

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

## V2 acceptance changes

The previous live run halted both shards on a bare precision-loss message;
the specific offending symbol and field were not retained, so the exact
root cause is unverified. V2 decouples quantity precision from order-entry
lot size and preserves up to 16 decimal digits, using checked u128.
Price data is still required to be exactly representable and tick-aligned.
No rounding, price coarsening, silent symbol exclusions or false reconciliation.

Storage uses a bounded compressed-output writer and reserves headroom before
writing. Maximum reservation is 16 MiB per segment, smaller for small
batches. Conservative reservation can remove old segments before the journal
reaches 600 MiB. No promise of a full 24-hour history if it does not fit.
The actual free-space probe may reflect the host filesystem rather than
the platform's enforced ephemeral quota. The explicit managed byte limit
is independent of that probe. Platform logs, image layers, other directories
and billing are not controlled by the journal. No new resources are needed.

Status schema is `jackal-rust-capacity-v2`; compare shard hashes only within
the same version. `qualification_degraded` is a conservative alarm, not the
whole acceptance decision. Review coverage, boot IDs, reported retention
bounds, gap/late counters, resource headroom and explicit final status.
No production use of data marked partial or merely observed.

Offline heavy physical-cap test (explicit; omitted from Docker's routine
test run to avoid expensive build work):
```
cargo test --locked --release physical_production_cap_dense_stress -- --ignored --nocapture
```

Live acceptance: run the existing two free services only, after checking
account billing and build allowances. Do not enable C01–C05 routing.
At least one synchronized 24-hour run across both shards: no crash,
no quarantine, no unaccounted symbol or ID gap, no sustained CPU throttling,
no unexpected storage truncation for the agreed lookback, no missing
resource metrics. Inspect p95 lag, peak memory, storage retention, data
conservation, and full-universe manifest. Include a real high-volume market
period and test restart/gap recovery before production approval. Reconcile
closed-bar quantities/quote volume against an independent native source
before granting decision-boundary authority. Listing/delisting refresh,
durable history, approved retrieval and reconciliation remain production
work; a capacity pass is not a production approval.
