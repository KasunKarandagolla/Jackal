//! Exact USD-M aggregate trade aggregation (V4). No order or account APIs.
//! Preserves 100% V3 compatibility for `discover()`, `trade()`, `seal()` and `tests/parity.rs`,
//! while adding lossless `pricePrecision` execution scale, `order_tick_units` tracking,
//! metadata epochs, quarantine recovery metadata, and optional verified-zero-trade markers.

use anyhow::{anyhow, bail, ensure, Context, Result};
use collector_proto::{is_valid_symbol, QualityStatus};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
};

pub const MINUTE: u64 = 60_000;
const GRACE: u64 = 5_000;
pub const LAG_BOUNDS: [u64; 8] = [100, 250, 500, 1000, 2000, 5000, 10000, 30000];
pub const DEFAULT_FUTURE_TS_TOLERANCE_MS: u64 = 15_000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Spec {
    pub symbol: String,
    pub price_scale: u32,
    pub qty_scale: u32,
    pub tick_units: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_tick_units: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub metadata_epoch: u32,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}
fn is_false(v: &bool) -> bool {
    !*v
}

pub fn wide_units(value: &str, scale: u32) -> Result<u128> {
    ensure!(scale <= 16 && value.len() <= 40, "decimal bounds");
    let (whole, frac) = value.split_once('.').unwrap_or((value, ""));
    ensure!(
        !whole.is_empty() && whole.bytes().all(|x| x.is_ascii_digit()),
        "invalid whole"
    );
    ensure!(!value.contains('.') || !frac.is_empty(), "empty fraction");
    ensure!(frac.bytes().all(|x| x.is_ascii_digit()), "invalid fraction");
    let mut n = 0u128;
    for digit in whole.bytes() {
        n = n
            .checked_mul(10)
            .and_then(|x| x.checked_add((digit - b'0') as u128))
            .context("units overflow")?;
    }
    for i in 0..scale as usize {
        let d = frac.as_bytes().get(i).copied().unwrap_or(b'0');
        n = n
            .checked_mul(10)
            .and_then(|x| x.checked_add((d - b'0') as u128))
            .context("units overflow")?;
    }
    ensure!(
        frac.as_bytes()
            .get(scale as usize..)
            .unwrap_or(&[])
            .iter()
            .all(|x| *x == b'0'),
        "precision loss"
    );
    Ok(n)
}

pub fn units(value: &str, scale: u32) -> Result<u64> {
    u64::try_from(wide_units(value, scale)?).context("price units overflow")
}

fn scale(s: &str) -> Result<u32> {
    let fraction = s.split_once('.').map(|(_, f)| f).unwrap_or("");
    let n = fraction.trim_end_matches('0').len() as u32;
    ensure!(n <= 16 && units(s, n)? > 0, "nonpositive precision");
    Ok(n)
}

#[derive(Deserialize)]
struct ExchangeInfo {
    symbols: Vec<Contract>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
    symbol: String,
    status: String,
    contract_type: String,
    quote_asset: String,
    margin_asset: String,
    #[serde(default)]
    price_precision: Option<u32>,
    quantity_precision: u32,
    filters: Vec<Filter>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Filter {
    filter_type: String,
    tick_size: Option<String>,
    step_size: Option<String>,
}

/// V3-compatible discovery used by existing `tests/parity.rs`.
pub fn discover(body: &[u8]) -> Result<Vec<Spec>> {
    discover_inner(body, false, 0)
}

/// V4 discovery: stores lossless execution prices at `max(scale(tickSize), pricePrecision)`
/// (`tick_units = 1`), keeping `order_tick_units = units(tickSize, price_scale)` separately
/// so off-order-tick execution prints (e.g. AGTUSDT/BRUSDT/QUSDT/币安人生USDT) are retained
/// verbatim without silent rounding or false quarantine.
pub fn discover_v4(body: &[u8], metadata_epoch: u32) -> Result<Vec<Spec>> {
    discover_inner(body, true, metadata_epoch)
}

fn discover_inner(body: &[u8], v4_exec_precision: bool, metadata_epoch: u32) -> Result<Vec<Spec>> {
    let info: ExchangeInfo = serde_json::from_slice(body)?;
    let mut map = BTreeMap::new();
    for s in info.symbols {
        if s.status != "TRADING"
            || s.contract_type != "PERPETUAL"
            || s.quote_asset != "USDT"
            || s.margin_asset != "USDT"
        {
            continue;
        }
        ensure!(is_valid_symbol(&s.symbol), "unsupported contract symbol");
        let tick = s
            .filters
            .iter()
            .find(|f| f.filter_type == "PRICE_FILTER")
            .and_then(|f| f.tick_size.as_deref())
            .context("price filter")?;
        let step = s
            .filters
            .iter()
            .find(|f| f.filter_type == "LOT_SIZE")
            .and_then(|f| f.step_size.as_deref())
            .context("lot filter")?;
        let tick_scale = scale(tick)?;
        let declared = scale(step)?.max(s.quantity_precision);
        ensure!(declared <= 16, "quantity scale");
        let qs = 16;
        let spec = if v4_exec_precision {
            let ps = tick_scale.max(s.price_precision.unwrap_or(tick_scale));
            ensure!(ps <= 12, "price scale exceeds V4 bound");
            let order_tick = units(tick, ps)?;
            ensure!(order_tick > 0, "order_tick_units must be positive");
            Spec {
                symbol: s.symbol.clone(),
                price_scale: ps,
                qty_scale: qs,
                tick_units: 1,
                order_tick_units: Some(order_tick),
                metadata_epoch,
            }
        } else {
            Spec {
                symbol: s.symbol.clone(),
                price_scale: tick_scale,
                qty_scale: qs,
                tick_units: units(tick, tick_scale)?,
                order_tick_units: None,
                metadata_epoch: 0,
            }
        };
        ensure!(map.insert(s.symbol, spec).is_none(), "duplicate symbol");
    }
    ensure!(!map.is_empty(), "empty market");
    Ok(map.into_values().collect())
}

/// Stable shard membership under relisting; compare full universe hash on both hosts.
pub fn shard_for(symbol: &str) -> usize {
    (Sha256::digest(symbol.as_bytes())[7] & 1) as usize
}

pub fn manifest_hash(s: &[Spec]) -> Result<String> {
    // Exclude runtime metadata_epoch so daily re-checks of an unchanged universe
    // produce an identical digest regardless of epoch counter.
    let normalized: Vec<Spec> = s
        .iter()
        .map(|spec| Spec {
            metadata_epoch: 0,
            ..spec.clone()
        })
        .collect();
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(&normalized)?)))
}

#[derive(Debug, Deserialize)]
pub struct Trade<'a> {
    #[serde(rename = "e")]
    pub kind: &'a str,
    #[serde(rename = "s", borrow)]
    pub symbol: Cow<'a, str>,
    #[serde(rename = "a")]
    pub id: u64,
    #[serde(rename = "T")]
    pub ts: u64,
    #[serde(rename = "p")]
    pub price: &'a str,
    #[serde(rename = "q")]
    pub qty: &'a str,
    #[serde(rename = "m")]
    pub buyer_maker: bool,
    #[serde(rename = "st", default)]
    pub market: Option<u8>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Level {
    pub buy: u128,
    pub sell: u128,
    pub count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Row {
    pub symbol: String,
    pub minute_ms: u64,
    pub price_scale: u32,
    pub qty_scale: u32,
    pub tick_units: u64,
    pub open: u64,
    pub high: u64,
    pub low: u64,
    pub close: u64,
    pub open_ms: u64,
    pub close_ms: u64,
    pub buy: u128,
    pub sell: u128,
    pub quote: u128,
    pub count: u64,
    pub first_id: u64,
    pub last_id: u64,
    pub quality: String,
    pub levels: Vec<(u64, u128, u128, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_tick_units: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub off_order_tick_count: u64,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub metadata_epoch: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_recv_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_recv_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub verified_zero_activity: bool,
}

struct Bucket {
    open: u64,
    high: u64,
    low: u64,
    close: u64,
    open_ms: u64,
    close_ms: u64,
    first_recv_ms: u64,
    last_recv_ms: u64,
    buy: u128,
    sell: u128,
    quote: u128,
    count: u64,
    off_order_tick_count: u64,
    first_id: u64,
    last_id: u64,
    metadata_epoch: u32,
    partial: bool,
    levels: BTreeMap<u64, Level>,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct Counters {
    pub processed: u64,
    pub accepted_ids: u64,
    pub duplicate_or_out_of_order: u64,
    pub out_of_order: u64,
    pub missing_id_count: u64,
    pub gap_events: u64,
    pub late_after_seal: u64,
    pub pre_ack_frames: u64,
    pub reconnects: u64,
    pub capacity_exceeded: u64,
    pub rejected_trades: u64,
    pub quarantined_frames: u64,
    pub off_order_tick_trades: u64,
    pub future_ts_anomalies: u64,
    pub metadata_epoch_changes: u64,
    pub quarantine_recoveries: u64,
    pub sealed_partial: u64,
    pub sealed_observed_contiguous: u64,
    pub sealed_verified_zero: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct QuarantineRecord {
    pub symbol: String,
    pub reason_code: String,
    pub first_fault_id: u64,
    pub last_seen_id: u64,
    pub first_fault_ms: u64,
    pub last_fault_ms: u64,
    pub quarantined_frames: u64,
    pub metadata_epoch: u32,
    pub detail: String,
}

#[derive(Clone, Default, Debug, Serialize)]
pub struct SymbolState {
    pub last_id: Option<u64>,
    pub last_seen_ms: Option<u64>,
    pub gap_events: u64,
    pub off_order_tick_count: u64,
    pub metadata_epoch: u32,
    pub quarantine: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantine_detail: Option<QuarantineRecord>,
    #[serde(skip)]
    epoch: Option<u64>,
    /// Minute whose price-level capacity was exhausted; trades for that
    /// symbol-minute are dropped (bucket stays `partial`) until the next minute.
    #[serde(skip)]
    capacity_blocked_minute: Option<u64>,
}

pub struct Accumulator {
    pub specs: Vec<Spec>,
    index: HashMap<String, usize>,
    active: BTreeMap<(usize, u64), Bucket>,
    pub symbols: Vec<SymbolState>,
    pub counts: Counters,
    pub bins: usize,
    pub peak_bins: usize,
    pub peak_lag: u64,
    pub lag_hist: [u64; 9],
    per_symbol_cap: usize,
    global_cap: usize,
    sealed_before: u64,
    epoch: u64,
    ready_ms: Option<u64>,
    /// Tracks whether a disconnect/gap invalidated the current minute for quiet verification.
    last_disconnect_ms: Option<u64>,
    pub future_ts_tolerance_ms: u64,
    pub emit_verified_zero: bool,
    pub max_seal_duration_us: u64,
    pub last_seal_ms: Option<u64>,
}

#[derive(Debug)]
struct SymbolFault {
    reason_code: &'static str,
    detail: String,
}
impl std::fmt::Display for SymbolFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
impl std::error::Error for SymbolFault {}

fn add(a: u128, b: u128) -> Result<u128> {
    a.checked_add(b).context("accumulator overflow")
}

impl Accumulator {
    pub fn new(specs: Vec<Spec>, global_cap: usize, per_symbol_cap: usize) -> Result<Self> {
        let mut index = HashMap::with_capacity(specs.len());
        let mut symbols = Vec::with_capacity(specs.len());
        for (i, s) in specs.iter().enumerate() {
            ensure!(
                s.tick_units > 0 && s.price_scale <= 16 && s.qty_scale <= 16,
                "invalid spec"
            );
            if let Some(ot) = s.order_tick_units {
                ensure!(ot > 0, "invalid order_tick_units");
            }
            ensure!(
                index.insert(s.symbol.clone(), i).is_none(),
                "duplicate spec"
            );
            symbols.push(SymbolState {
                metadata_epoch: s.metadata_epoch,
                ..SymbolState::default()
            });
        }
        Ok(Self {
            specs,
            index,
            active: BTreeMap::new(),
            symbols,
            counts: Counters::default(),
            bins: 0,
            peak_bins: 0,
            peak_lag: 0,
            lag_hist: [0; 9],
            per_symbol_cap,
            global_cap,
            sealed_before: 0,
            epoch: 0,
            ready_ms: None,
            last_disconnect_ms: None,
            future_ts_tolerance_ms: 5_000,
            emit_verified_zero: false,
            max_seal_duration_us: 0,
            last_seal_ms: None,
        })
    }

    /// Enable V4 resilience settings (15s future skew tolerance without crashing shard,
    /// plus optional verified zero-activity markers on live-contiguous quiet minutes).
    pub fn with_v4_defaults(mut self) -> Self {
        self.future_ts_tolerance_ms = DEFAULT_FUTURE_TS_TOLERANCE_MS;
        self.emit_verified_zero = true;
        self
    }

    pub fn connected(&mut self, ms: u64) {
        self.ready_ms = Some(ms);
    }

    pub fn disconnected(&mut self) {
        self.ready_ms = None;
        self.epoch += 1;
        self.last_disconnect_ms = Some(u64::MAX);
        for b in self.active.values_mut() {
            b.partial = true;
        }
    }

    pub fn disconnected_at(&mut self, ms: u64) {
        self.ready_ms = None;
        self.epoch += 1;
        self.last_disconnect_ms = Some(ms);
        for b in self.active.values_mut() {
            b.partial = true;
        }
    }

    /// Refresh changed symbol metadata safely at a clean boundary without mixing two epochs.
    /// Returns list of symbols whose spec updated (including any recovered from quarantine).
    pub fn apply_metadata_updates(
        &mut self,
        updated: &[Spec],
        new_epoch: u32,
        seal_rows_out: &mut BTreeMap<u64, Vec<Row>>,
    ) -> Result<Vec<String>> {
        let mut changed = Vec::new();
        for new_spec in updated {
            let Some(&i) = self.index.get(&new_spec.symbol) else {
                continue;
            };
            let cur = &self.specs[i];
            if cur.price_scale == new_spec.price_scale
                && cur.qty_scale == new_spec.qty_scale
                && cur.tick_units == new_spec.tick_units
                && cur.order_tick_units == new_spec.order_tick_units
            {
                continue;
            }
            ensure!(
                new_spec.tick_units > 0 && new_spec.price_scale <= 16 && new_spec.qty_scale <= 16,
                "invalid updated spec"
            );
            // Flush any active buckets for this symbol under old epoch, marked partial.
            let sym_keys: Vec<_> = self
                .active
                .range((i, 0)..=(i, u64::MAX))
                .map(|(k, _)| *k)
                .collect();
            for key @ (_, minute) in sym_keys {
                let mut b = self.active.remove(&key).expect("active key");
                self.bins -= b.levels.len();
                b.partial = true;
                self.counts.sealed_partial += 1;
                let row = self.bucket_to_row(i, minute, b, "partial");
                seal_rows_out.entry(minute).or_default().push(row);
            }
            let mut spec_copy = new_spec.clone();
            spec_copy.metadata_epoch = new_epoch;
            self.specs[i] = spec_copy;
            self.symbols[i].metadata_epoch = new_epoch;
            self.symbols[i].epoch = None; // force first post-epoch minute partial
            self.counts.metadata_epoch_changes += 1;
            if self.symbols[i].quarantine.take().is_some() {
                self.symbols[i].quarantine_detail = None;
                self.counts.quarantine_recoveries += 1;
            }
            changed.push(new_spec.symbol.clone());
        }
        Ok(changed)
    }

    pub fn has_quarantined(&self) -> bool {
        self.symbols.iter().any(|s| s.quarantine.is_some())
    }

    pub fn quarantined_records(&self, max: usize) -> Vec<QuarantineRecord> {
        self.symbols
            .iter()
            .filter_map(|s| s.quarantine_detail.clone())
            .take(max)
            .collect()
    }

    fn partial_symbol(&mut self, i: usize) {
        for (_, b) in self.active.range_mut((i, 0)..=(i, u64::MAX)) {
            b.partial = true;
        }
    }

    fn bucket_to_row(&self, i: usize, minute: u64, b: Bucket, quality: &str) -> Row {
        let spec = &self.specs[i];
        Row {
            symbol: spec.symbol.clone(),
            minute_ms: minute,
            price_scale: spec.price_scale,
            qty_scale: spec.qty_scale,
            tick_units: spec.tick_units,
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            open_ms: b.open_ms,
            close_ms: b.close_ms,
            buy: b.buy,
            sell: b.sell,
            quote: b.quote,
            count: b.count,
            first_id: b.first_id,
            last_id: b.last_id,
            quality: quality.into(),
            levels: b
                .levels
                .into_iter()
                .map(|(p, l)| (p, l.buy, l.sell, l.count))
                .collect(),
            order_tick_units: spec.order_tick_units,
            off_order_tick_count: b.off_order_tick_count,
            metadata_epoch: b.metadata_epoch,
            first_recv_ms: if self.emit_verified_zero {
                Some(b.first_recv_ms)
            } else {
                None
            },
            last_recv_ms: if self.emit_verified_zero {
                Some(b.last_recv_ms)
            } else {
                None
            },
            verified_zero_activity: false,
        }
    }

    /// Only identified numeric/symbol-local input faults are isolated.
    /// Price-level capacity overflow isolates only that symbol-minute (see
    /// `capacity_blocked_minute`); unknown schema and infrastructure errors remain fatal.
    pub fn ingest(&mut self, t: &Trade<'_>, recv: u64) -> Result<()> {
        ensure!(
            t.kind == "aggTrade" && t.market.unwrap_or(1) == 1,
            "unexpected market/event"
        );
        if let Some(&i) = self.index.get(t.symbol.as_ref()) {
            if self.symbols[i].quarantine.is_some() {
                self.counts.quarantined_frames += 1;
                if let Some(qr) = self.symbols[i].quarantine_detail.as_mut() {
                    qr.quarantined_frames += 1;
                    qr.last_seen_id = qr.last_seen_id.max(t.id);
                    qr.last_fault_ms = qr.last_fault_ms.max(t.ts);
                }
                return Ok(());
            }
        }
        match self.trade(t, recv) {
            Err(e) if e.downcast_ref::<SymbolFault>().is_some() => {
                let sf = e.downcast_ref::<SymbolFault>().unwrap();
                let i = self.index[t.symbol.as_ref()];
                self.counts.rejected_trades += 1;
                self.partial_symbol(i);
                let detail = format!(
                    "symbol={} id={} ts={} price={:?} qty={:?} price_scale={} qty_scale={} tick={} error={}",
                    t.symbol,
                    t.id,
                    t.ts,
                    t.price.chars().take(48).collect::<String>(),
                    t.qty.chars().take(48).collect::<String>(),
                    self.specs[i].price_scale,
                    self.specs[i].qty_scale,
                    self.specs[i].tick_units,
                    sf.detail
                );
                self.symbols[i].quarantine_detail = Some(QuarantineRecord {
                    symbol: t.symbol.to_string(),
                    reason_code: sf.reason_code.into(),
                    first_fault_id: t.id,
                    last_seen_id: t.id,
                    first_fault_ms: t.ts,
                    last_fault_ms: t.ts,
                    quarantined_frames: 0,
                    metadata_epoch: self.specs[i].metadata_epoch,
                    detail: detail.chars().take(480).collect(),
                });
                self.symbols[i].quarantine = Some(detail);
                Ok(())
            }
            other => other,
        }
    }

    pub fn trade(&mut self, t: &Trade<'_>, recv: u64) -> Result<()> {
        ensure!(
            t.kind == "aggTrade" && t.market.unwrap_or(1) == 1,
            "unexpected market/event"
        );
        let i = *self
            .index
            .get(t.symbol.as_ref())
            .context("unexpected symbol")?;
        if t.ts == 0 {
            return Err(SymbolFault {
                reason_code: "zero_ts",
                detail: "zero event time".into(),
            }
            .into());
        }
        if t.ts > recv.saturating_add(self.future_ts_tolerance_ms) {
            if self.future_ts_tolerance_ms > 5_000 {
                self.counts.future_ts_anomalies += 1;
                return Err(SymbolFault {
                    reason_code: "future_ts",
                    detail: format!(
                        "event time {} ahead of recv {} by {}ms",
                        t.ts,
                        recv,
                        t.ts.saturating_sub(recv)
                    ),
                }
                .into());
            }
            bail!("invalid event time");
        }
        let old = self.symbols[i].last_id;
        if let Some(a) = old {
            if t.id <= a {
                self.counts.duplicate_or_out_of_order += 1;
                if t.id < a {
                    self.counts.out_of_order += 1;
                    self.symbols[i].gap_events += 1;
                    self.partial_symbol(i);
                }
                return Ok(());
            }
        }
        let gap = old.is_some_and(|a| t.id - a > 1);
        if gap {
            self.counts.gap_events += 1;
            self.counts.missing_id_count += t.id - old.unwrap() - 1;
            self.symbols[i].gap_events += 1;
            self.partial_symbol(i);
        }
        let minute = t.ts / MINUTE * MINUTE;
        if minute < self.sealed_before {
            self.counts.late_after_seal += 1;
            self.symbols[i].gap_events += 1;
            self.symbols[i].last_id = Some(t.id);
            self.symbols[i].last_seen_ms = Some(recv);
            self.counts.accepted_ids += 1;
            self.partial_symbol(i);
            return Ok(());
        }
        // Capacity-isolated symbol-minute: trades at NEW price levels are
        // dropped for this minute only (bucket already marked partial), but
        // trades at already-known levels need no new bin and are accepted
        // exactly via the normal path below. Unparseable prices fall through
        // so the usual SymbolFault quarantine handling still applies.
        if self.symbols[i].capacity_blocked_minute == Some(minute) {
            let price_scale = self.specs[i].price_scale;
            let known_level = units(t.price, price_scale).is_ok_and(|p| {
                self.active
                    .get(&(i, minute))
                    .is_some_and(|b| b.levels.contains_key(&p))
            });
            if !known_level && units(t.price, price_scale).is_ok() {
                self.symbols[i].last_id = Some(t.id);
                self.symbols[i].last_seen_ms = Some(recv);
                self.counts.accepted_ids += 1;
                self.counts.processed += 1;
                return Ok(());
            }
        }
        if self.symbols[i]
            .capacity_blocked_minute
            .is_some_and(|m| minute > m)
        {
            self.symbols[i].capacity_blocked_minute = None;
        }
        let spec = &self.specs[i];
        let p = units(t.price, spec.price_scale).map_err(|e| SymbolFault {
            reason_code: "price_precision",
            detail: format!("price: {e}"),
        })?;
        let q = wide_units(t.qty, spec.qty_scale).map_err(|e| SymbolFault {
            reason_code: "qty_precision",
            detail: format!("quantity: {e}"),
        })?;
        if p == 0 || q == 0 {
            return Err(SymbolFault {
                reason_code: "zero_value",
                detail: "zero price or quantity".into(),
            }
            .into());
        }
        if p % spec.tick_units != 0 {
            return Err(SymbolFault {
                reason_code: "off_tick_strict",
                detail: "zero or off-tick price/quantity".into(),
            }
            .into());
        }
        let is_off_order_tick = spec
            .order_tick_units
            .is_some_and(|ot| p % ot != 0);
        let trade_quote = (p as u128).checked_mul(q).ok_or_else(|| SymbolFault {
            reason_code: "overflow",
            detail: "trade notional overflow".into(),
        })?;
        let key = (i, minute);
        let first = self.symbols[i].epoch != Some(self.epoch);
        let partial = first || gap || self.ready_ms.is_none_or(|ms| minute < ms);
        let b = self.active.entry(key).or_insert_with(|| Bucket {
            open: p,
            high: p,
            low: p,
            close: p,
            open_ms: t.ts,
            close_ms: t.ts,
            first_recv_ms: recv,
            last_recv_ms: recv,
            buy: 0,
            sell: 0,
            quote: 0,
            count: 0,
            off_order_tick_count: 0,
            first_id: t.id,
            last_id: t.id,
            metadata_epoch: spec.metadata_epoch,
            partial,
            levels: BTreeMap::new(),
        });
        if gap {
            b.partial = true;
        }
        let new = !b.levels.contains_key(&p);
        if new && (b.levels.len() >= self.per_symbol_cap || self.bins >= self.global_cap) {
            self.counts.capacity_exceeded += 1;
            b.partial = true;
            self.symbols[i].capacity_blocked_minute = Some(minute);
            self.symbols[i].last_id = Some(t.id);
            self.symbols[i].last_seen_ms = Some(recv);
            self.counts.accepted_ids += 1;
            self.counts.processed += 1;
            eprintln!(
                "capacity_exceeded symbol={} minute_ms={} levels={} bins={} trade_id={}",
                spec.symbol,
                minute,
                b.levels.len(),
                self.bins,
                t.id
            );
            return Ok(());
        }
        let prev = b.levels.get(&p).copied().unwrap_or_default();
        let (buy, sell, level_buy, level_sell) = if t.buyer_maker {
            (b.buy, add(b.sell, q)?, prev.buy, add(prev.sell, q)?)
        } else {
            (add(b.buy, q)?, b.sell, add(prev.buy, q)?, prev.sell)
        };
        let quote = add(b.quote, trade_quote)?;
        let count = b.count.checked_add(1).context("count overflow")?;
        let level_count = prev.count.checked_add(1).context("level count overflow")?;
        b.levels.insert(
            p,
            Level {
                buy: level_buy,
                sell: level_sell,
                count: level_count,
            },
        );
        if new {
            self.bins += 1;
            self.peak_bins = self.peak_bins.max(self.bins);
        }
        b.buy = buy;
        b.sell = sell;
        b.quote = quote;
        b.count = count;
        if is_off_order_tick {
            b.off_order_tick_count += 1;
            self.symbols[i].off_order_tick_count += 1;
            self.counts.off_order_tick_trades += 1;
        }
        b.first_recv_ms = b.first_recv_ms.min(recv);
        b.last_recv_ms = b.last_recv_ms.max(recv);
        if t.ts < b.open_ms {
            b.open = p;
            b.open_ms = t.ts;
        }
        if t.ts >= b.close_ms {
            b.close = p;
            b.close_ms = t.ts;
        }
        b.high = b.high.max(p);
        b.low = b.low.min(p);
        b.last_id = t.id;
        self.symbols[i].last_id = Some(t.id);
        self.symbols[i].last_seen_ms = Some(recv);
        self.symbols[i].epoch = Some(self.epoch);
        self.counts.accepted_ids += 1;
        self.counts.processed += 1;
        let lag = recv.saturating_sub(t.ts);
        self.peak_lag = self.peak_lag.max(lag);
        let j = LAG_BOUNDS
            .iter()
            .position(|x| lag <= *x)
            .unwrap_or(LAG_BOUNDS.len());
        self.lag_hist[j] += 1;
        Ok(())
    }

    /// True if the collector was continuously connected & acknowledged across `[start, end)`.
    pub fn is_live_across(&self, start_ms: u64, end_ms: u64) -> bool {
        let Some(ready) = self.ready_ms else {
            return false;
        };
        if ready > start_ms {
            return false;
        }
        match self.last_disconnect_ms {
            Some(u64::MAX) => false,
            Some(dc) if dc >= start_ms && dc < end_ms => false,
            _ => true,
        }
    }

    pub fn seal(&mut self, stamp: u64, finish: bool) -> BTreeMap<u64, Vec<Row>> {
        let timer = std::time::Instant::now();
        let boundary = stamp.saturating_sub(GRACE) / MINUTE * MINUTE;
        let prev_sealed_before = self.sealed_before;
        self.sealed_before = self.sealed_before.max(boundary);
        let keys: Vec<_> = self
            .active
            .keys()
            .filter(|(_, m)| finish || *m < boundary)
            .copied()
            .collect();
        let mut groups: BTreeMap<u64, Vec<Row>> = BTreeMap::new();
        for key @ (i, minute) in keys {
            let b = self.active.remove(&key).expect("key from active");
            self.bins -= b.levels.len();
            let partial = b.partial || (finish && minute >= boundary);
            let quality = if partial {
                self.counts.sealed_partial += 1;
                "partial"
            } else {
                self.counts.sealed_observed_contiguous += 1;
                "observed_contiguous"
            };
            let row = self.bucket_to_row(i, minute, b, quality);
            groups.entry(minute).or_default().push(row);
        }
        // Emit explicit `verified_zero_trade` markers ONLY when enabled AND live continuity
        // held across the entire newly closed minute(s).
        if self.emit_verified_zero && !finish && prev_sealed_before > 0 && boundary > prev_sealed_before {
            let mut m = prev_sealed_before;
            let mut emitted_minutes = 0usize;
            while m < boundary && emitted_minutes < 10 {
                if self.is_live_across(m, m + MINUTE) {
                    let present: std::collections::HashSet<&str> = groups
                        .get(&m)
                        .map(|rows| rows.iter().map(|r| r.symbol.as_str()).collect())
                        .unwrap_or_default();
                    let mut zeros = Vec::new();
                    for (i, spec) in self.specs.iter().enumerate() {
                        if !present.contains(spec.symbol.as_str())
                            && self.symbols[i].quarantine.is_none()
                            && self.symbols[i].epoch == Some(self.epoch)
                        {
                            self.counts.sealed_verified_zero += 1;
                            zeros.push(Row {
                                symbol: spec.symbol.clone(),
                                minute_ms: m,
                                price_scale: spec.price_scale,
                                qty_scale: spec.qty_scale,
                                tick_units: spec.tick_units,
                                open: 0,
                                high: 0,
                                low: 0,
                                close: 0,
                                open_ms: m,
                                close_ms: m,
                                buy: 0,
                                sell: 0,
                                quote: 0,
                                count: 0,
                                first_id: self.symbols[i].last_id.unwrap_or(0),
                                last_id: self.symbols[i].last_id.unwrap_or(0),
                                quality: QualityStatus::VerifiedZeroTrade.as_str().into(),
                                levels: Vec::new(),
                                order_tick_units: spec.order_tick_units,
                                off_order_tick_count: 0,
                                metadata_epoch: spec.metadata_epoch,
                                first_recv_ms: Some(stamp),
                                last_recv_ms: Some(stamp),
                                verified_zero_activity: true,
                            });
                        }
                    }
                    if !zeros.is_empty() {
                        groups.entry(m).or_default().extend(zeros);
                    }
                }
                m += MINUTE;
                emitted_minutes += 1;
            }
        }
        let elapsed_us = timer.elapsed().as_micros() as u64;
        self.max_seal_duration_us = self.max_seal_duration_us.max(elapsed_us);
        self.last_seal_ms = Some(stamp);
        groups
    }

    pub fn observed(&self) -> usize {
        self.symbols.iter().filter(|s| s.last_id.is_some()).count()
    }

    pub fn p95(&self) -> Option<u64> {
        let n = self.lag_hist.iter().sum::<u64>();
        if n == 0 {
            return None;
        }
        let mut count = 0u64;
        for (i, v) in self.lag_hist.iter().enumerate() {
            count += v;
            if (count as u128) * 100 >= (n as u128) * 95 {
                return LAG_BOUNDS.get(i).copied().or(Some(30001));
            }
        }
        None
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Profile {
    pub poc: u64,
    pub val: u64,
    pub vah: u64,
    pub captured: u128,
    pub total: u128,
}

pub fn profile(levels: &BTreeMap<u64, Level>, percent: u32) -> Result<Profile> {
    ensure!(
        percent > 0 && percent <= 100 && !levels.is_empty(),
        "invalid profile"
    );
    let mut bins = Vec::new();
    let mut total = 0u128;
    for (p, l) in levels {
        let volume = add(l.buy, l.sell)?;
        if volume > 0 {
            bins.push((*p, volume));
            total = add(total, volume)?;
        }
    }
    ensure!(total > 0, "empty volume");
    let mut poc = 0usize;
    for i in 1..bins.len() {
        if bins[i].1 > bins[poc].1 {
            poc = i;
        }
    }
    let goal = total
        .checked_mul(percent as u128)
        .and_then(|x| x.checked_add(99))
        .context("target overflow")?
        / 100;
    let (mut lo, mut hi) = (poc, poc);
    let mut captured = bins[poc].1;
    while captured < goal {
        let left = lo.checked_sub(1).map(|i| bins[i].1);
        let right = bins.get(hi + 1).map(|x| x.1);
        match (left, right) {
            (Some(l), Some(r)) if l >= r => {
                lo -= 1;
                captured = add(captured, l)?;
            }
            (Some(_), Some(r)) | (None, Some(r)) => {
                hi += 1;
                captured = add(captured, r)?;
            }
            (Some(l), None) => {
                lo -= 1;
                captured = add(captured, l)?;
            }
            (None, None) => return Err(anyhow!("profile expansion failed")),
        }
    }
    Ok(Profile {
        poc: bins[poc].0,
        val: bins[lo].0,
        vah: bins[hi].0,
        captured,
        total,
    })
}

pub fn summarize(rows: &[Row], start: u64, end: u64) -> Result<serde_json::Value> {
    ensure!(
        end > start && start % MINUTE == 0 && end % MINUTE == 0,
        "invalid bounds"
    );
    ensure!(!rows.is_empty(), "no rows");
    let first = &rows[0];
    let mut seen = BTreeMap::new();
    let mut levels: BTreeMap<u64, Level> = BTreeMap::new();
    let (mut buy, mut sell, mut quote) = (0u128, 0u128, 0u128);
    let mut qualified = true;
    for r in rows {
        ensure!(
            r.symbol == first.symbol
                && r.price_scale == first.price_scale
                && r.qty_scale == first.qty_scale
                && r.tick_units == first.tick_units,
            "mixed contract/grid"
        );
        ensure!(
            r.minute_ms >= start
                && r.minute_ms < end
                && r.minute_ms % MINUTE == 0
                && seen.insert(r.minute_ms, r).is_none(),
            "invalid or duplicate minute"
        );
        ensure!(
            r.tick_units > 0 && r.first_id <= r.last_id && r.count > 0,
            "invalid row"
        );
        let (mut rb, mut rs, mut rq, mut rc) = (0u128, 0u128, 0u128, 0u64);
        let mut last = 0;
        for &(p, b, s, n) in &r.levels {
            ensure!(
                p > last && p % r.tick_units == 0 && n > 0 && add(b, s)? > 0,
                "bad level"
            );
            last = p;
            rb = add(rb, b)?;
            rs = add(rs, s)?;
            rq = add(
                rq,
                (p as u128)
                    .checked_mul(add(b, s)?)
                    .context("quote overflow")?,
            )?;
            rc = rc.checked_add(n).context("count overflow")?;
            let l = levels.entry(p).or_default();
            l.buy = add(l.buy, b)?;
            l.sell = add(l.sell, s)?;
            l.count = l.count.checked_add(n).context("count overflow")?;
        }
        ensure!(
            (rb, rs, rq, rc) == (r.buy, r.sell, r.quote, r.count),
            "row not conserved"
        );
        ensure!(
            r.levels.first().is_some_and(|l| l.0 == r.low)
                && r.levels.last().is_some_and(|l| l.0 == r.high)
                && r.levels.iter().any(|l| l.0 == r.open)
                && r.levels.iter().any(|l| l.0 == r.close)
                && r.open_ms >= r.minute_ms
                && r.close_ms >= r.open_ms
                && r.close_ms < r.minute_ms.saturating_add(MINUTE),
            "invalid OHLC evidence"
        );
        buy = add(buy, r.buy)?;
        sell = add(sell, r.sell)?;
        quote = add(quote, r.quote)?;
        qualified &= r.quality == "observed_contiguous";
    }
    qualified &= seen.len() as u64 == (end - start) / MINUTE;
    let open = seen.first_key_value().context("empty minutes")?.1.open;
    let close = seen.last_key_value().context("empty minutes")?.1.close;
    let mut prev: Option<u64> = None;
    let mut cvd = Vec::new();
    let mut cum = 0i128;
    for (minute, r) in seen {
        if let Some(p) = prev {
            qualified &= p.checked_add(1) == Some(r.first_id);
        }
        prev = Some(r.last_id);
        let delta = i128::try_from(r.buy)?
            .checked_sub(i128::try_from(r.sell)?)
            .context("delta overflow")?;
        cum = cum.checked_add(delta).context("CVD overflow")?;
        cvd.push(serde_json::json!({"minute_ms":minute,"delta_units":delta,"observed_cumulative_units":cum,
            "open":r.open,"high":r.high,"low":r.low,"close":r.close,"observed_quality":r.quality}));
    }
    let total = add(buy, sell)?;
    let p = profile(&levels, 70)?;
    let (low, low_flow) = levels.first_key_value().context("empty levels")?;
    let (high, high_flow) = levels.last_key_value().context("empty levels")?;
    Ok(serde_json::json!({
        "schema":"jackal-rust-profile-v1","symbol":first.symbol,"start_ms":start,"end_ms":end,
        "quality":if qualified{"observed_contiguous_not_reconciled"}else{"partial"},
        "price_scale":first.price_scale,"qty_scale":first.qty_scale,"tick_units":first.tick_units,
        "buy_units":buy,"sell_units":sell,"observed_cvd_units":cum,"cvd":cvd,
        "vwap_price_units_fraction":{"numerator":quote,"denominator":total},
        "price_flow_evidence":{"open":open,"close":close,"low":low,"high":high,
            "signed_price_progress_units":(close as i128)-(open as i128),"low_executed_flow":low_flow,"high_executed_flow":high_flow,
            "interpretation":"not_confirmed_absorption_or_exhaustion"},
        "profile":p,"value_area_method":"70pct_occupied_bin_expansion_lower_tie",
        "footprint":levels,"production_routable":false
    }))
}
