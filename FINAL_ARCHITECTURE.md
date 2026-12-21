# Jackal collector V3 — integrated retention, transport and local intelligence contract
Status: production-intended release candidate; no automatic production authority.
Parent: collector-rust-v2, 0e3cd4d1d691b211e111421a9f321f468a2fafbf.
No change to running V2 qualification, no new cloud resource, no paid build, no exchange order/account access.

## 1. Purpose and non-goals
Observe all eligible Binance USD-M USDT perpetuals, using two existing free
Northflank services and stable hash sharding. BTCUSDT hashes to shard 1,
ETHUSDT to shard 0. All symbols remain eligible, no scanner-derived exclusions.
Server owns exact aggregation, storage ceilings and immutable transfer; Jackal
owns local cache, multi-window calculation and reasoning. Basis remains optional
supplementary data rather than a mandatory fallback. Native Binance remains the
source for candles, live prices, depth, funding and OI. This collector observes
aggregate market trades only, not full exchange executions/orderbook.
Liquidations, historical orderbook replay and cross-venue flow are NOT added.
No trade execution, no route enabling, no LLM polling, no public write access
to data. Focus is a bounded authenticated collection preference, not a trade.

## 2. Concrete cloud storage policy
Per service (0.1 shared vCPU, 256 MB nominal memory, 1 GB ephemeral):
| Lane | Observations | Window | Maximum age | Hard budget |
| --- | --- | --- | --- | ---: |
| flow | Every assigned symbol, compact exact buy/sell/notional/price/IDs/count | 5m UTC | 7d | 75 MiB |
| profile | Every assigned symbol, exact observed price-bin buy/sell counts | 15m UTC; exact pressure fragments | 48h | 345 MiB |
| benchmark | BTCUSDT / ETHUSDT assigned to that shard, complete minute detail | 1m | 24h | 120 MiB |
| focus | Up to 8 approved nonbenchmark symbols per shard | 1m, prospective lease | 4h | 60 MiB |
| **Total** | | | | **600 MiB** |

Age is a maximum, not guaranteed retention. Each partition independently
evicts its own oldest data before exceeding its cap. Deliberately use static
hard partitions instead of cross-lane lending; spare capacity is intentionally
unallocated to other lanes until validated. This guarantees focus/altcoin writes
cannot evict benchmark minute data from another lane. Actual available history
and eviction causes are observable. A 150 MiB filesystem free-space target is
checked independently. Platform-specific ephemeral accounting can differ;
outside journal usage and open unlinked files also consume real resources.
No paid volumes; immutable gzip segment size <=16 MiB including temporary write.
One writer per lane, fsync then atomic rename, startup owned-temp cleanup,
strict committed filename, SHA-256 bound into filename. No global raw tick store.
A V2 journal in the same mounted /data must be exported before migration; V3
refuses a legacy .gz journal rather than silently deleting evidence.

### Exact adaptive profiles
The hot-path accumulator still ingests 1m trade windows with explicit gap,
duplicate, reconnect, late and numeric validation. No fabricated zero bars.
Flow rollups discard level arrays immediately. Profile rollups merge exact
observed price bins and preserve totals; a 15m window may consist of shorter
non-overlapping fragments if memory pressure requires it. Memory limits:
100,000 active minute bins, 5,000 per symbol; profile rollup 120,000 ordinary
bins + 24,000 reserved benchmark bins, 12,000 per symbol. Predict pressure
before merging; flush exact fragment rather than round/coarsen/drop levels.
If an input cannot fit even an empty fragment, profile unavailable and flow
totals retained; counters degrade qualification. Checked arithmetic and
unexpected infrastructure/schema faults fail closed. Clock grid is UTC;
a first/last incomplete interval is marked partial. Missing quiet intervals
are unknown, not zero.

### Focus and analytical lifespan
POST focus replaces the per-shard preference list (max 8, 60–7200s TTL).
Effective at the next UTC minute boundary; no reconstruction of prior
minute detail, no universal scanner and no price/risk conditions from the
collector. Focus does not change broad profile or flow coverage. A focus
lease is volatile; restarts expire it. Focus window may be evicted earlier
under pressure. Jackal can preserve important fetched episodes in its own
existing evidence store; no hard pinning cloud data indefinitely.

## 3. Transport contract (already implemented)
Enable explicitly: ENABLE_DATA_API=1, DATA_TOKEN (>=32 chars, separate from
STATUS_TOKEN). Reuse each existing HTTPS code.run port 8080. Do not add public
shell, FTP, arbitrary file endpoint or database. Prefer restricted ingress when
available; no new service or paid resource implied. Never send tokens in URL
or logs; use Authorization: Bearer TOKEN. No redirects on local client.
| Route | Method | Purpose |
| --- | --- | --- |
| /health | GET | Public minimal process health, not a data quality statement |
| /status | GET | Existing STATUS_TOKEN-authenticated diagnostics |
| /v1/manifest | GET | DATA_TOKEN, boot, shard, full universe/shard digest, assignment, status/quality |
| /v1/catalog/{lane}?after={id} | GET | At most 256 current-boot immutable segments + continuation |
| /v1/segment/{lane}/{id} | GET | Bounded gzip stream, SHA-256 header and filename |
| /v1/focus | POST | Replace prospective focus preferences, no trading actions |

Rate limit globally per data API thread: at most one accepted request per
200ms; client paces at 250ms and retries only 429 boundedly. One streaming
request at a time (no server-side arbitrary analytics, raw table loops or
unbounded task queue). Strong random secret, HTTPS, strict route and file-name
allowlist, reject wrong shard/boot and unknown focus symbols, bounded segment
and body lengths. API uses a separate HTTP thread, but shares service CPU,
memory and bandwidth; actual latency and impact must be measured. Slow
authorized client can occupy HTTP thread; collection continues independently.
No claim of protection from all public ingress abuse; disable data API when
not needed or use private forwarding. A disappearing segment yields 404;
the client reports it rather than pretending it was fetched.

Record envelope: interval_ms, observed_minutes, profile_available, row.
row uses exact integer fields: price_scale, qty_scale, tick_units, OHLC,
buy/sell/quote, count (aggregate messages, not individual fills), time/IDs
and sorted level arrays. Divide price by 10^price_scale, volume by
10^qty_scale, quote by both. Serialize/parse arbitrary integers without
JS-number rounding. Source is Binance aggregate trade, not an orderbook.
Flow rows contain no levels by design; never interpret empty levels as
zero volume. Profile fragments are minute-aligned, contained in one
15m UTC bucket, contiguous or explicitly partial. No duplicate/overlapping
source lane records. Different lanes overlap intentionally; don't sum both.

## 4. Jackal client (included, stdlib Python 3.11+)
`jackal/collector_client.py` needs no external dependencies, direct HTTPS
transport, no Basis/LLM/exchange credential access. Verify both assignments
and same universe, disjoint full universe, boot, SHA-256, size, decompression
bounds and integer conservation. Local SQLite transactional ingest per
segment; no silent replacement of conflicting evidence. Cursor incremental
sync per boot + lane. On interruption resume committed receipts. Do not mix
different boots; if restart, new boot, gaps and window scope are explicit.
A local cache is not an authoritative exchange reconciliation.

Set environment privately through OpenBot vault/agent host:
JACKAL_COLLECTOR_0_URL / JACKAL_COLLECTOR_1_URL
JACKAL_COLLECTOR_0_TOKEN / JACKAL_COLLECTOR_1_TOKEN
JACKAL_CACHE_MAX_MIB (optional, default 2048; SQLite pages bounded, rollback
journal and other host storage require extra space).
No values are committed. Use exact verified HTTPS origins. Store cache in
Jackal's own approved isolated research root, not another agent's workspace.

```
python collector_client.py --db /approved/root/jackal_market.sqlite3 sync
python collector_client.py --db /approved/root/jackal_market.sqlite3 market START_MS END_MS
python collector_client.py --db /approved/root/jackal_market.sqlite3 cards START_MS END_MS BTCUSDT ETHUSDT --lane profile
python collector_client.py --db /approved/root/jackal_market.sqlite3 query SHARD BOOT SYMBOL START_MS END_MS --lane profile
python collector_client.py --db /approved/root/jackal_market.sqlite3 query SHARD BOOT SYMBOL START_MS END_MS --lane benchmark --levels
python collector_client.py focus SHARD SYMBOL1 SYMBOL2 --ttl 3600
```
START/END Unix UTC milliseconds, exclusive end; flow 5m, profile 15m,
benchmark/focus 1m, daily 1d query boundaries. Profile internally merges
pressure fragments without overlap. market emits all assigned symbols,
including explicit unavailable/null observations; cards max 16 symbols.
No raw ladder in LLM context by default. --levels for local charting only.
Sync optional --limit 1..256 per shard/lane; 16 default, bounded pages;
repeat if limited, avoid unbounded fetching. Schedule host-side only while
Jackal PC is online or trigger before each research cycle; suggested 1–5m
deterministic sync after measurement, no additional LLM wake-ups. No new
always-on cloud host. Local archives: flow 30d, profiles 7d, benchmark
2d, focus 1d, daily profile 30d. Auto-build closed UTC daily profiles once
profile lane catches up; benchmark minute fallback if it improves a partial
daily profile. Daily/weekly analysis from local daily records, not another
cloud duplicate. Keep day profile incomplete when data missing, don't
combine boots silently. SQLite page ceiling does not promise host disk
quota including transient rollback journal. Cache may stop at limit; owner
can change cap or prune local data without changing server code. If Jackal
offline longer than cloud retention, lost history cannot be reconstructed
from these collectors. No guarantee of daily archive while offline.

## 5. Component responsibilities
C01: benchmarks, whole-market flow summaries, session context.
C02: prioritise structure and methodology, no fixed scanner or quotas.
C03: broad market table, compare flow distributions, targeted cards.
C04: observed exact profile, event footprints when retained, path and cost
judgment; native independent slippage/depth and current candles still needed.
C05: compile rules, request focus for live hypotheses, use only completed
fresh data with explicit window and coverage; use native exchange quote
for live entry/SL/execution checks. Collector is not a subsecond order router.
5m flow and 15m profile normally become available around close + 5s plus
write and fetch; minute detail similarly. Profile fragments can be earlier;
do not mistake a partial 15m for a completed one. HTTP latency, CPU and
throughput are unknown until remote testing. Source is supporting evidence
only. No G1 decision authority until independent reconciliation and explicit
owner acceptance. Absorption/exhaustion are interpretations of price progress
and executed flow, not direct observations. Do not use aggregate message
counts as individual fills or native volume as full-market cross-venue truth.

## 6. Operations and acceptance
Keep existing CI/CD OFF. Do not disturb running V2 24h test.
After V2 evidence captured, check free billing and storage; deploy this one
candidate to both existing services, no new services/addons/build plans.
ENABLE_LOAD_TEST=1, ENABLE_CONTINUOUS=0, same UTC TEST_START_UTC/TEST_END_UTC
(exactly 24h maximum), SHARD=0 or 1, SYMBOL_LIMIT=0, DATA_DIR=/data,
PORT=8080, existing private STATUS_TOKEN, ENABLE_DATA_API=1, dedicated DATA_TOKEN.
Run /app/jackal-collector --status; schema jackal-rust-capacity-v3, separate
boot/shard and same schedule. Verify local client sync and focus; confirm
resource and retention metrics while retrieval is active. No production routing.

After live acceptance, same binary supports ENABLE_CONTINUOUS=1,
ENABLE_LOAD_TEST=0 with explicitly bounded owner-approved start/end UTC
lease (<=30d). No separate collector deployment/code release needed just
to enable data retrieval, focus or ongoing lease. Runtime environment
changes may restart containers and lose ephemeral history; collect evidence.
Continuous mode refreshes exchange manifest daily, halts on universe/grid
change rather than silently changing shard scope; owner-controlled restart
may be needed. Disconnect handling preserves gap information; no automatic
gap backfill or claims of crash continuity. Reconnection may take place on
planned WebSocket refresh. Automatic indefinite renewal is intentionally not
implemented.

Acceptance targets: both shard hashes/assignments reconcile; 24h minimum
continuous test with real peak activity; zero unexpected crashes, OOM,
quarantine or profile-capacity drops; exact conservation and explicit
missing intervals; measure P95 lag <1s as target, sustained CPU <70%
of 0.1 vCPU as target, memory <180MiB target, 600MiB managed ceiling,
acceptable retention and transfer versus actual free-account billing.
Capacity evictions are observable, may require shorter retrieval interval
or owner rejection if retention insufficient. Reconcile closed bars with
native source (total and taker quantities/notional; feed scope differences
not silently corrected), test actual reconnect/replacement and endpoint
latency, focus expiry and missing-window behavior, then bind Jackal.
No production approval implied by local tests or a passing V2 run.
