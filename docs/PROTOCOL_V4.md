# Hosted Collector V4 & Local Rust Plugin V1 — Shared Protocol Specification (`OBC4` v1)

**Status:** Frozen baseline protocol (`protocol_version = 4`, `frame_version = 1`)  
**Parent baseline:** Jackal `collector-rust-v3` commit `98c7205f1016232131717cfe46379925a683e874`

## 1. Identity & Primary Key (Fixes Preliminary Stress-Harness Defect C1)
Every immutable segment is uniquely identified by:
`(shard, boot_id, lane, start_ms, part, revision)` with `symbol_partition` and `sha256` validated.
- `shard`: `0` (260 syms incl. `ETHUSDT`) or `1` (257 syms incl. `BTCUSDT`).
- `boot_id`: 32-char lowercase hex timestamp + PID + entropy/nonce.
- `lane`: `"flow"` (5m), `"profile"` (15m UTC; adaptive non-overlapping pressure fragments `[start_ms, end_ms)`), `"benchmark"` (1m BTC/ETH), `"focus"` (1m optional leased <=8/shard, OFF by default). Local DB additionally supports derived `"daily"` (1d UTC).
- `part` / `expected_parts`: deterministic symbol-partition splits when a single logical window would exceed the 16 MiB compressed segment bound (`0 <= part < expected_parts`).
- `revision`: monotonically increasing immutable correction version (`0` original; `>=1` correction carrying `supersedes_sha256`).
- Filenames never contain symbol names (prevents Unicode/path issues on Windows and Linux):
  - V3-compatible: `minute-{start_ms:013}-{boot_id:32}-{seq:06}-{sha256:64}.jsonl.gz`
  - V4 split/revised: `seg-{start_ms:013}-{end_ms:013}-{boot_id:32}-p{part:02}r{rev:02}-{seq:06}-{sha256:64}.jsonl.gz`

Observation row PK: `(shard, boot_id, lane, symbol, start_ms, part, revision)`.
Cross-boot overlaps are never silently merged; both boots remain distinguishable.

## 2. Exact Numeric Scale, Price Levels & Four-Symbol Precision Fix (Fixes Defect C2)
- Price-level 4-tuple: `[price_units, buy_qty_units, sell_qty_units, agg_count]`
  - `agg_count`: number of Binance `aggTrade` messages (NOT individual exchange fills).
  - `buy_qty_units`: taker buy base quantity (`buyer_maker == false`) scaled by `10^qty_scale` (`qty_scale = 16`).
  - `sell_qty_units`: taker sell base quantity (`buyer_maker == true`) scaled by `10^qty_scale` (`qty_scale = 16`).
  - `quote`: `sum(price_units * (buy_qty_units + sell_qty_units))` in checked `u128`, scaled by `10^(price_scale + qty_scale)`.
  - `levels`: strictly increasing `price_units > 0`, `buy + sell > 0`, `agg_count > 0`, `price_units % tick_units == 0`, `levels[0].0 == low`, `levels[-1].0 == high`.
- **Execution precision vs order-entry `tickSize`:**
  Live public Binance USD-M audit proved **441/517** eligible symbols have `pricePrecision > scale(PRICE_FILTER.tickSize)` and emit off-order-tick `aggTrade` prices (e.g. `AGTUSDT` `0.0320810` vs `tickSize=0.0000100`; `BRUSDT` `0.3172600` vs `tickSize=0.0001000`; `币安人生USDT` `0.4985400` vs `tickSize=0.0001000`).
  - V4 sets `price_scale = max(scale(tickSize), pricePrecision)` (up to 12; checked overflow), `tick_units = 1` (lossless representation grid unit), and records `order_tick_units = units(tickSize, price_scale)` separately.
  - Trades where `p % order_tick_units != 0` are preserved **EXACTLY without rounding or coercion** and counted in `off_order_tick_count` (`has_off_tick_prices = true`).
  - Genuinely unparseable/finer-than-`pricePrecision`/zero/overflow trades quarantine **only that symbol**, record exact quarantined ID range and bounded diagnostic, and trigger rate-limited `exchangeInfo` refresh (`metadata_epoch` increment recovers cleanly on next boundary without mixing grids).

## 3. Lossless SQLite Encoding (Local Plugin V1)
- Native SQLite `INTEGER` for signed-64-bit-safe integers (`0..=i64::MAX`).
- Values `> i64::MAX` (`u64` high range and `u128` `buy`/`sell`/`quote`) stored as minimal big-endian `BLOB` (1..=16 bytes; storage class distinguishes `INTEGER` vs `BLOB`, zero float substitution, 100% lossless across `0..=u128::MAX`).
- Sparse 4-tuple ladders encoded with delta-ULEB128 + zlib(fast) (`magic=0x4C, ver=1`), bounded at 32 MiB expanded.
- Consumer JSON outputs emit exact integers (and optional decimal strings for JS-safe consumers).

## 4. `OBC4` Binary Framing (`POST /v4/pull`)
Content-Type: `application/x-openbot-obc4`, header `X-OBC4-Version: 1`, `Cache-Control: no-store`.
Original immutable `.jsonl.gz` bytes are streamed **as-is** (never recompressed or base64-encoded).

Fixed 18-byte big-endian prefix:
| Offset | Bytes | Type | Meaning |
|---:|---:|---|---|
| 0 | 4 | ASCII | Magic `OBC4` |
| 4 | 1 | `u8` | `frame_version = 1` |
| 5 | 1 | `u8` | `frame_type`: `1=MANIFEST`, `2=SEGMENT`, `3=SUMMARY`, `4=ERROR` |
| 6 | 4 | `u32 BE` | `header_len` (`1..=16384`) |
| 10 | 8 | `u64 BE` | `payload_len` (`0` for types 1/3/4; `1..=16777216` for type 2) |

Followed by `header_len` UTF-8 JSON bytes and `payload_len` exact gzip bytes.
- Every `SEGMENT` frame carries full key, `compressed_bytes`, `sha256` of original compressed bytes, `metadata_epoch`, `seal_ms`, `publish_ms`, `quality`, `has_off_tick_prices`, `supersedes_sha256`.
- A missing terminal `SUMMARY` frame always indicates an **incomplete transfer** (never complete coverage), while already-verified complete `SEGMENT` frames may commit individually.
- `SUMMARY` lists explicit `RangeOutcome` entries (`satisfied | partial | unavailable | evicted | deferred | unknown`) with `missing_intervals`, `evicted_reason`, `oldest_retained_ms`, `newest_retained_ms`, and stateless `continuation` cursor bound to `catalog_generation`.

## 5. HTTP Routes
Existing V3 routes preserved: `GET /health`, `GET /status`, `GET /v1/manifest`, `GET /v1/catalog/{lane}`, `GET /v1/segment/{lane}/{id}`, `POST /v1/focus`.
New V4 routes (auth `Authorization: Bearer <DATA_TOKEN>`, separate from `STATUS_TOKEN`):
- `GET /v4/status` — boot/universe/epochs, lane horizons, eviction watermarks, prior-boot availability, CPU/RAM/throttling/lag/queue/fsync/error/byte telemetry, `host_state` (`normal | constrained | degraded | recovery`).
- `POST /v4/pull` — bounded request (`<=16` ranges, soft `2 MiB / 64 segs`, hard `16 MiB`, `<=30 s` stream duration), serves current and retained prior boots when requested, streams `OBC4` frames one file at a time (64 KiB read buffer). Returns `429` or `503` with `Retry-After` header when paced/overloaded.

## 6. Quality & Coverage Semantics
`complete`, `observed_contiguous`, `verified_zero_trade`, `partial`, `missing`, `stale`, `quarantined`, `unknown`, `evicted`, `correction`.
- Row absence is never zero activity.
- `verified_zero_trade` is only emitted with live acknowledged socket continuity across the entire window and no quarantine/gap.
- Separate timestamps: `open_ms`/`close_ms` (event), `first_recv_ms`/`last_recv_ms` (socket receipt), `seal_ms`, `publish_ms`, `ingest_ms`.
