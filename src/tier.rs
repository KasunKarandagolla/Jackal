//! Bounded, information-specific export journal (V4). No account or order APIs.
//! Preserves V3 lane budgets (flow 75, profile 345, benchmark 120, focus 60 = 600 MiB)
//! and adaptive 15m pressure fragments, while adding:
//! - Deterministic symbol-partition splitting when a segment exceeds 16 MiB compressed.
//! - Shared in-memory catalog snapshot for O(log N) V1/V4 serving with zero directory scans.
//! - `HostPressureState` hysteresis state machine (Normal / Constrained / Degraded / Recovery).
//! - Clean handling of `verified_zero_activity` rows without corrupting real OHLC.

use crate::journal::{CatalogEntry, CommitMeta, Journal, SegmentTooLarge, MIB};
use anyhow::{ensure, Context, Result};
use collector_proto::{HostPressureState, LaneHorizon, QualityStatus};
use jackal_collector::{Row, MINUTE};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
};

pub const LANES: [&str; 4] = ["flow", "profile", "benchmark", "focus"];
pub const CAPS: [u64; 4] = [75 * MIB, 345 * MIB, 120 * MIB, 60 * MIB];
const AGE: [u64; 4] = [7 * 86_400_000, 2 * 86_400_000, 86_400_000, 4 * 3_600_000];
const PROFILE_BINS: usize = 120_000;
const BENCH_PROFILE_BINS: usize = 24_000;
const SYMBOL_BINS: usize = 12_000;
pub type Focus = Arc<Mutex<HashMap<String, (u64, u64)>>>;

/// Read-only catalog view shared between writer loop and HTTP API thread(s).
#[derive(Clone, Default)]
pub struct SharedCatalog {
    pub lanes: BTreeMap<String, Vec<CatalogEntry>>,
    pub horizons: Vec<LaneHorizon>,
    pub available_boots: Vec<String>,
    pub catalog_generation: u64,
    pub host_state: HostPressureState,
    pub metadata_epoch: u32,
}

pub type CatalogHandle = Arc<Mutex<SharedCatalog>>;

#[derive(Clone, Serialize)]
pub struct Record {
    pub interval_ms: u64,
    pub observed_minutes: u32,
    pub profile_available: bool,
    pub row: Row,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub part: u16,
    #[serde(default, skip_serializing_if = "is_one_u16")]
    pub expected_parts: u16,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub revision: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_ms: Option<u64>,
}

fn is_zero_u16(v: &u16) -> bool {
    *v == 0
}
fn is_one_u16(v: &u16) -> bool {
    *v == 1
}

struct Agg {
    r: Record,
    last_minute: u64,
    has_trade: bool,
    levels: BTreeMap<u64, (u128, u128, u64)>,
}

impl Agg {
    fn new(row: &Row, start: u64, interval: u64, profile: bool) -> Self {
        let mut r = row.clone();
        r.minute_ms = start;
        r.levels = Vec::new();
        r.buy = 0;
        r.sell = 0;
        r.quote = 0;
        r.count = 0;
        r.off_order_tick_count = 0;
        Self {
            r: Record {
                interval_ms: interval,
                observed_minutes: 0,
                profile_available: profile,
                row: r,
                part: 0,
                expected_parts: 1,
                revision: 0,
                seal_ms: None,
            },
            last_minute: 0,
            has_trade: false,
            levels: BTreeMap::new(),
        }
    }

    fn add(&mut self, row: &Row, bins: &mut usize, profile: bool) -> Result<bool> {
        let r = &mut self.r.row;
        ensure!(
            r.symbol == row.symbol
                && r.price_scale == row.price_scale
                && r.qty_scale == row.qty_scale
                && r.tick_units == row.tick_units,
            "mixed grid"
        );
        ensure!(
            row.minute_ms >= r.minute_ms
                && row.minute_ms < r.minute_ms + self.r.interval_ms
                && (self.r.observed_minutes == 0 || row.minute_ms > self.last_minute),
            "window order"
        );
        if row.verified_zero_activity {
            if self.r.observed_minutes > 0 && self.last_minute + MINUTE != row.minute_ms {
                r.quality = "partial".into();
            }
            self.last_minute = row.minute_ms;
            self.r.observed_minutes += 1;
            return Ok(true);
        }
        if self.r.observed_minutes > 0
            && (self.last_minute + MINUTE != row.minute_ms
                || (self.has_trade && r.last_id.checked_add(1) != Some(row.first_id)))
        {
            r.quality = "partial".into();
        }
        if row.quality != "observed_contiguous" {
            r.quality = "partial".into();
        }
        if self.r.observed_minutes == 0 && row.minute_ms != r.minute_ms {
            r.quality = "partial".into();
        }
        if !self.has_trade {
            r.open = row.open;
            r.high = row.high;
            r.low = row.low;
            r.close = row.close;
            r.open_ms = row.open_ms;
            r.close_ms = row.close_ms;
            r.first_id = row.first_id;
            r.last_id = row.last_id;
            r.first_recv_ms = row.first_recv_ms;
            r.last_recv_ms = row.last_recv_ms;
            r.verified_zero_activity = false;
            if r.quality == "verified_zero_trade" {
                r.quality = row.quality.clone();
            }
            self.has_trade = true;
        } else {
            r.high = r.high.max(row.high);
            r.low = r.low.min(row.low);
            r.close = row.close;
            r.close_ms = row.close_ms;
            r.last_id = row.last_id;
            r.last_recv_ms = match (r.last_recv_ms, row.last_recv_ms) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
        }
        r.buy = r.buy.checked_add(row.buy).context("buy overflow")?;
        r.sell = r.sell.checked_add(row.sell).context("sell overflow")?;
        r.quote = r.quote.checked_add(row.quote).context("quote overflow")?;
        r.count = r.count.checked_add(row.count).context("count overflow")?;
        r.off_order_tick_count = r
            .off_order_tick_count
            .checked_add(row.off_order_tick_count)
            .context("off_tick overflow")?;
        self.last_minute = row.minute_ms;
        self.r.observed_minutes += 1;
        if profile && self.r.profile_available {
            let extra = row
                .levels
                .iter()
                .filter(|(p, _, _, _)| !self.levels.contains_key(p))
                .count();
            let cap = if is_benchmark(&row.symbol) {
                BENCH_PROFILE_BINS
            } else {
                PROFILE_BINS
            };
            if self.levels.len() + extra > SYMBOL_BINS || *bins + extra > cap {
                *bins -= self.levels.len();
                self.levels.clear();
                self.r.profile_available = false;
                return Ok(false);
            }
            for &(p, b, s, n) in &row.levels {
                let l = self.levels.entry(p).or_default();
                l.0 = l.0.checked_add(b).context("level buy overflow")?;
                l.1 = l.1.checked_add(s).context("level sell overflow")?;
                l.2 = l.2.checked_add(n).context("level count overflow")?;
            }
            *bins += extra;
        }
        Ok(true)
    }

    fn finish(mut self, bins: &mut usize) -> Record {
        if !self.has_trade {
            self.r.row.verified_zero_activity = true;
            self.r.row.quality = if self.r.observed_minutes as u64 == self.r.interval_ms / MINUTE {
                QualityStatus::VerifiedZeroTrade.as_str().into()
            } else {
                "partial".into()
            };
            self.r.profile_available = false;
            self.r.row.levels.clear();
            return self.r;
        }
        if self.r.observed_minutes as u64 != self.r.interval_ms / MINUTE {
            self.r.row.quality = "partial".into();
        }
        *bins -= self.levels.len();
        self.r.row.levels = self
            .levels
            .into_iter()
            .map(|(p, (b, s, n))| (p, b, s, n))
            .collect();
        self.r
    }
}

pub struct TierStore {
    lanes: [Journal; 4],
    flow: BTreeMap<String, Agg>,
    profile: BTreeMap<String, Agg>,
    flow_start: Option<u64>,
    profile_start: Option<u64>,
    bins: usize,
    benchmark_bins: usize,
    peak_bins: usize,
    profile_drops: u64,
    profile_splits: u64,
    partition_splits: u64,
    focus: Focus,
    catalog: CatalogHandle,
    metadata_epoch: u32,
    host_state: HostPressureState,
    clean_recovery_ticks: u8,
}

pub fn is_benchmark(s: &str) -> bool {
    matches!(s, "BTCUSDT" | "ETHUSDT")
}

fn one(row: &Row) -> Record {
    Record {
        interval_ms: MINUTE,
        observed_minutes: 1,
        profile_available: !row.verified_zero_activity,
        row: row.clone(),
        part: 0,
        expected_parts: 1,
        revision: 0,
        seal_ms: None,
    }
}

fn summarize_quality(records: &[Record]) -> (QualityStatus, bool, u32) {
    let mut all_ok = !records.is_empty();
    let mut any_off_tick = false;
    let mut max_epoch = 0u32;
    for rec in records {
        any_off_tick |= rec.row.off_order_tick_count > 0;
        max_epoch = max_epoch.max(rec.row.metadata_epoch);
        if rec.row.quality != "observed_contiguous"
            && rec.row.quality != "verified_zero_trade"
            && rec.row.quality != "complete"
        {
            all_ok = false;
        }
    }
    let q = if all_ok {
        QualityStatus::ObservedContiguous
    } else {
        QualityStatus::Partial
    };
    (q, any_off_tick, max_epoch)
}

impl TierStore {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(root: PathBuf, boot: String, focus: Focus) -> Result<Self> {
        Self::new_with_catalog(root, boot, focus, Arc::new(Mutex::new(SharedCatalog::default())))
    }

    pub fn new_with_catalog(
        root: PathBuf,
        boot: String,
        focus: Focus,
        catalog: CatalogHandle,
    ) -> Result<Self> {
        std::fs::create_dir_all(&root)?;
        let mut lanes = Vec::new();
        for i in 0..4 {
            let cadence = collector_proto::lane_cadence_ms(LANES[i]).unwrap_or(MINUTE);
            lanes.push(Journal::new_with_lane(
                root.join(LANES[i]),
                LANES[i].into(),
                cadence,
                boot.clone(),
                CAPS[i],
                150 * MIB,
                AGE[i],
            )?);
        }
        let store = Self {
            lanes: lanes.try_into().ok().context("lanes")?,
            flow: BTreeMap::new(),
            profile: BTreeMap::new(),
            flow_start: None,
            profile_start: None,
            bins: 0,
            benchmark_bins: 0,
            peak_bins: 0,
            profile_drops: 0,
            profile_splits: 0,
            partition_splits: 0,
            focus,
            catalog,
            metadata_epoch: 0,
            host_state: HostPressureState::Normal,
            clean_recovery_ticks: 0,
        };
        store.publish_catalog();
        Ok(store)
    }

    pub fn set_metadata_epoch(&mut self, epoch: u32) {
        self.metadata_epoch = epoch;
        self.publish_catalog();
    }

    #[allow(dead_code)]
    pub fn catalog_handle(&self) -> CatalogHandle {
        self.catalog.clone()
    }

    pub fn update_pressure(&mut self, mem_bytes: Option<u64>, mem_limit_bytes: Option<u64>) {
        let total_disk: u64 = self
            .lanes
            .iter()
            .map(|j| j.stats.bytes + j.stats.unmanaged_bytes)
            .sum();
        let min_free = self
            .lanes
            .iter()
            .map(|j| j.stats.free_bytes)
            .min()
            .unwrap_or(u64::MAX);
        let mem_ratio = match (mem_bytes, mem_limit_bytes) {
            (Some(m), Some(lim)) if lim > 0 => (m as f64) / (lim as f64),
            (Some(m), None) => (m as f64) / ((256 * MIB) as f64),
            _ => 0.0,
        };
        let degraded = mem_ratio >= 0.78
            || total_disk >= 570 * MIB
            || min_free < 175 * MIB
            || self.profile_drops > 0;
        let constrained = mem_ratio >= 0.68
            || total_disk >= 480 * MIB
            || min_free < 200 * MIB;
        let next = if degraded {
            self.clean_recovery_ticks = 0;
            HostPressureState::Degraded
        } else if constrained {
            self.clean_recovery_ticks = 0;
            HostPressureState::Constrained
        } else {
            match self.host_state {
                HostPressureState::Degraded | HostPressureState::Constrained => {
                    self.clean_recovery_ticks = 1;
                    HostPressureState::Recovery
                }
                HostPressureState::Recovery => {
                    self.clean_recovery_ticks = self.clean_recovery_ticks.saturating_add(1);
                    if self.clean_recovery_ticks >= 3 {
                        HostPressureState::Normal
                    } else {
                        HostPressureState::Recovery
                    }
                }
                HostPressureState::Normal => HostPressureState::Normal,
            }
        };
        if next != self.host_state {
            self.host_state = next;
            self.publish_catalog();
        }
    }

    #[allow(dead_code)]
    pub fn host_state(&self) -> HostPressureState {
        self.host_state
    }

    fn publish_catalog(&self) {
        let mut map = BTreeMap::new();
        let mut horizons = Vec::with_capacity(4);
        let mut boots = HashSet::new();
        let mut gen_sum = 0u64;
        for (i, j) in self.lanes.iter().enumerate() {
            let entries = j.snapshot_entries();
            for b in j.available_boots() {
                boots.insert(b);
            }
            horizons.push(LaneHorizon {
                lane: LANES[i].into(),
                retained_segments: j.stats.retained_segments,
                bytes: j.stats.bytes,
                oldest_ms: j.stats.oldest_minute_ms,
                newest_ms: j.stats.newest_minute_ms,
                oldest_evicted_through_ms: j.stats.oldest_evicted_through_ms,
                eviction_reason: j.stats.last_eviction_reason.clone(),
                age_evictions: j.stats.age_evictions,
                capacity_evictions: j.stats.capacity_evictions,
                free_space_evictions: j.stats.free_space_evictions,
                prior_boot_segments: j.stats.prior_boot_segments,
            });
            gen_sum = gen_sum.saturating_add(j.stats.catalog_generation);
            map.insert(LANES[i].into(), entries);
        }
        let mut avail: Vec<String> = boots.into_iter().collect();
        avail.sort();
        if let Ok(mut cat) = self.catalog.lock() {
            cat.lanes = map;
            cat.horizons = horizons;
            cat.available_boots = avail;
            cat.catalog_generation = gen_sum;
            cat.host_state = self.host_state;
            cat.metadata_epoch = self.metadata_epoch;
        }
    }

    fn commit(&mut self, lane: usize, start: u64, records: Vec<Record>, stamp: u64) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        // Under Degraded pressure, shed optional focus lane writes first to protect core.
        if lane == 3 && matches!(self.host_state, HostPressureState::Degraded) {
            return Ok(());
        }
        let end_ms = start.saturating_add(records[0].interval_ms);
        self.commit_part(lane, start, end_ms, records, stamp, 0, 1, false)?;
        self.publish_catalog();
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_part(
        &mut self,
        lane: usize,
        start: u64,
        end_ms: u64,
        mut records: Vec<Record>,
        stamp: u64,
        part: u16,
        expected_parts: u16,
        use_v4_name: bool,
    ) -> Result<()> {
        for r in &mut records {
            r.part = part;
            r.expected_parts = expected_parts;
            r.seal_ms = Some(stamp);
        }
        let levels = records.iter().map(|x| x.row.levels.len()).sum();
        let (quality, has_off_tick_prices, epoch) = summarize_quality(&records);
        let meta = CommitMeta {
            end_ms,
            part,
            expected_parts,
            revision: 0,
            row_count: records.len() as u32,
            metadata_epoch: epoch.max(self.metadata_epoch),
            quality,
            has_off_tick_prices,
            use_v4_name,
        };
        match self.lanes[lane].write_records_with_meta(start, &records, levels, stamp, meta) {
            Ok(_) => Ok(()),
            Err(e) if e.downcast_ref::<SegmentTooLarge>().is_some() && records.len() > 1 => {
                // Deterministically split by symbol partition (sorted order) — zero level loss!
                records.sort_by(|a, b| a.row.symbol.cmp(&b.row.symbol));
                let mid = records.len() / 2;
                let right = records.split_off(mid);
                self.partition_splits += 1;
                let total_parts = expected_parts.saturating_mul(2);
                self.commit_part(lane, start, end_ms, records, stamp, part * 2, total_parts, true)?;
                self.commit_part(lane, start, end_ms, right, stamp, part * 2 + 1, total_parts, true)?;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn flush_flow(&mut self, stamp: u64) -> Result<()> {
        if let Some(start) = self.flow_start.take() {
            let rows = std::mem::take(&mut self.flow)
                .into_values()
                .map(|a| a.finish(&mut self.bins))
                .collect();
            self.commit(0, start, rows, stamp)?;
        }
        Ok(())
    }

    fn flush_profile(&mut self, end: u64, stamp: u64) -> Result<()> {
        if let Some(start) = self.profile_start.take() {
            ensure!(
                end > start && end <= start / (15 * MINUTE) * (15 * MINUTE) + 15 * MINUTE,
                "profile fragment bounds"
            );
            let rows = std::mem::take(&mut self.profile)
                .into_values()
                .filter(|a| a.has_trade)
                .map(|mut a| {
                    a.r.interval_ms = end - start;
                    let bins = if is_benchmark(&a.r.row.symbol) {
                        &mut self.benchmark_bins
                    } else {
                        &mut self.bins
                    };
                    a.finish(bins)
                })
                .collect();
            self.commit(1, start, rows, stamp)?;
        }
        Ok(())
    }

    fn would_overflow(&self, rows: &[Row]) -> bool {
        let mut ordinary = self.bins;
        let mut benchmark = self.benchmark_bins;
        for r in rows {
            if r.verified_zero_activity {
                continue;
            }
            let prior = self.profile.get(&r.symbol);
            let extra = r
                .levels
                .iter()
                .filter(|(p, _, _, _)| prior.is_none_or(|a| !a.levels.contains_key(p)))
                .count();
            if prior.map_or(0, |a| a.levels.len()) + extra > SYMBOL_BINS {
                return true;
            }
            if is_benchmark(&r.symbol) {
                benchmark += extra;
            } else {
                ordinary += extra;
            }
        }
        ordinary > PROFILE_BINS || benchmark > BENCH_PROFILE_BINS
    }

    pub fn write(&mut self, minute: u64, rows: &[Row], stamp: u64) -> Result<()> {
        let flow = minute / (5 * MINUTE) * (5 * MINUTE);
        let profile = minute / (15 * MINUTE) * (15 * MINUTE);
        if self.flow_start.is_some_and(|m| m != flow) {
            self.flush_flow(stamp)?;
        }
        let mut split = false;
        if let Some(m) = self.profile_start {
            let boundary = m / (15 * MINUTE) * (15 * MINUTE) + 15 * MINUTE;
            if minute >= boundary {
                self.flush_profile(boundary, stamp)?;
            } else if minute > m && self.would_overflow(rows) {
                self.flush_profile(minute, stamp)?;
                self.profile_splits += 1;
                split = true;
            }
        }
        self.flow_start = Some(flow);
        if self.profile_start.is_none() {
            self.profile_start = Some(if split { minute } else { profile });
        }
        let fragment_start = self.profile_start.unwrap();
        let focus = {
            let mut f = self.focus.lock().unwrap();
            f.retain(|_, e| e.1 > minute);
            f.clone()
        };
        let mut hot = Vec::new();
        let mut selected = Vec::new();
        for r in rows {
            if is_benchmark(&r.symbol) {
                hot.push(one(r));
            } else if focus
                .get(&r.symbol)
                .is_some_and(|(start, end)| minute >= *start && minute < *end)
            {
                selected.push(one(r));
            }
            self.flow
                .entry(r.symbol.clone())
                .or_insert_with(|| Agg::new(r, flow, 5 * MINUTE, false))
                .add(r, &mut self.bins, false)?;
            if !r.verified_zero_activity {
                let bins = if is_benchmark(&r.symbol) {
                    &mut self.benchmark_bins
                } else {
                    &mut self.bins
                };
                if !self
                    .profile
                    .entry(r.symbol.clone())
                    .or_insert_with(|| {
                        Agg::new(r, fragment_start, profile + 15 * MINUTE - fragment_start, true)
                    })
                    .add(r, bins, true)?
                {
                    self.profile_drops += 1;
                }
            }
        }
        self.peak_bins = self.peak_bins.max(self.bins + self.benchmark_bins);
        self.commit(2, minute, hot, stamp)?;
        self.commit(3, minute, selected, stamp)?;
        if minute + MINUTE == flow + 5 * MINUTE {
            self.flush_flow(stamp)?;
        }
        if minute + MINUTE == profile + 15 * MINUTE {
            self.flush_profile(profile + 15 * MINUTE, stamp)?;
        }
        Ok(())
    }

    pub fn tick(&mut self, stamp: u64, finish: bool) -> Result<()> {
        let closed = stamp.saturating_sub(5_000);
        if self.flow_start.is_some_and(|m| finish || closed >= m + 5 * MINUTE) {
            self.flush_flow(stamp)?;
        }
        if let Some(m) = self.profile_start {
            let boundary = m / (15 * MINUTE) * (15 * MINUTE) + 15 * MINUTE;
            if finish || closed >= boundary {
                let end = if finish {
                    self.profile
                        .values()
                        .map(|a| a.last_minute + MINUTE)
                        .max()
                        .unwrap_or(m + MINUTE)
                        .min(boundary)
                } else {
                    boundary
                };
                self.flush_profile(end, stamp)?;
            }
        }
        Ok(())
    }

    pub fn trim(&mut self, stamp: u64) -> Result<()> {
        for j in &mut self.lanes {
            j.trim(stamp, 0)?;
        }
        self.publish_catalog();
        Ok(())
    }

    pub fn status(&self) -> serde_json::Value {
        serde_json::json!({
            "policy": "jackal-retention-v2",
            "host_state": self.host_state,
            "lanes": LANES.iter().zip(&self.lanes).map(|(n, j)| (*n, &j.stats)).collect::<BTreeMap<_, _>>(),
            "total_bytes": self.lanes.iter().map(|j| j.stats.bytes + j.stats.unmanaged_bytes).sum::<u64>(),
            "profile_active_bins": self.bins + self.benchmark_bins,
            "benchmark_profile_bins": self.benchmark_bins,
            "profile_peak_bins": self.peak_bins,
            "profile_capacity_drops": self.profile_drops,
            "profile_pressure_splits": self.profile_splits,
            "partition_splits": self.partition_splits,
            "capacity_evictions": self.lanes.iter().map(|j| j.stats.capacity_evictions).sum::<u64>(),
            "free_space_evictions": self.lanes.iter().map(|j| j.stats.free_space_evictions).sum::<u64>(),
            "prior_boot_segments": self.lanes.iter().map(|j| j.stats.prior_boot_segments).sum::<u64>(),
        })
    }

    pub fn degraded(&self) -> bool {
        self.profile_drops > 0
            || self
                .lanes
                .iter()
                .any(|j| j.stats.capacity_evictions > 0 || j.stats.free_space_evictions > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use serde_json::Value;
    use std::{
        fs,
        io::{BufRead, BufReader},
        time::Instant,
    };

    const START: u64 = 1_800_000_000_000;

    fn fixture(symbol: &str, m: u64, id: u64, levels: usize) -> Row {
        let l = (0..levels)
            .map(|i| {
                let p = 10000 + i as u64;
                let q = (p.wrapping_mul(id + 1).rotate_left((i % 63) as u32) % 100_000 + 1) as u128;
                (p, q, q + 1, 2)
            })
            .collect::<Vec<_>>();
        Row {
            symbol: symbol.into(),
            minute_ms: m,
            price_scale: 2,
            qty_scale: 16,
            tick_units: 1,
            open: 10000,
            high: 10000 + levels as u64 - 1,
            low: 10000,
            close: 10000 + levels as u64 - 1,
            open_ms: m + 1,
            close_ms: m + 59999,
            buy: l.iter().map(|x| x.1).sum(),
            sell: l.iter().map(|x| x.2).sum(),
            quote: l.iter().map(|x| x.0 as u128 * (x.1 + x.2)).sum(),
            count: 2 * levels as u64,
            first_id: id,
            last_id: id + 2 * levels as u64 - 1,
            quality: "observed_contiguous".into(),
            levels: l,
            order_tick_units: None,
            off_order_tick_count: 0,
            metadata_epoch: 0,
            first_recv_ms: None,
            last_recv_ms: None,
            verified_zero_activity: false,
        }
    }

    fn files(root: &std::path::Path, lane: &str) -> Vec<Value> {
        let mut rows = Vec::new();
        for e in fs::read_dir(root.join(lane)).unwrap().flatten() {
            if e.path().extension().is_some_and(|x| x == "gz") {
                for line in BufReader::new(GzDecoder::new(fs::File::open(e.path()).unwrap())).lines()
                {
                    rows.push(serde_json::from_str(&line.unwrap()).unwrap());
                }
            }
        }
        rows
    }

    #[test]
    fn tier_rollups_focus_and_missing_minute() {
        let root = std::env::temp_dir().join(format!("jackal-tier-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let focus: Focus =
            Arc::new(Mutex::new(HashMap::from([("ALTUSDT".into(), (START + MINUTE, START + 3 * MINUTE))])));
        let mut t = TierStore::new(root.clone(), "a".repeat(32), focus).unwrap();
        let mut expected = 0u128;
        for k in 0..15 {
            let m = START + k * MINUTE;
            let mut rs = vec![fixture("BTCUSDT", m, k * 4 + 1, 2)];
            if k != 7 {
                let alt = fixture("ALTUSDT", m, k * 4 + 1, 2);
                expected += alt.buy;
                rs.push(alt);
            }
            t.write(m, &rs, m + 65000).unwrap();
        }
        let f = files(&root, "flow");
        assert_eq!(f.len(), 6);
        assert!(f.iter().all(|r| r["profile_available"] == false));
        let p = files(&root, "profile");
        assert_eq!(p.len(), 2);
        let alt = p.iter().find(|r| r["row"]["symbol"] == "ALTUSDT").unwrap();
        assert_eq!(alt["observed_minutes"], 14);
        assert_eq!(alt["row"]["quality"], "partial");
        assert_eq!(alt["row"]["buy"].as_u64().unwrap() as u128, expected);
        assert_eq!(files(&root, "benchmark").len(), 15);
        assert_eq!(files(&root, "focus").len(), 2);
        drop(t);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn profile_capacity_is_explicit_and_flow_survives() {
        let r = fixture("ALTUSDT", START, 1, SYMBOL_BINS + 1);
        let mut a = Agg::new(&r, START, 15 * MINUTE, true);
        let mut bins = 0;
        assert!(!a.add(&r, &mut bins, true).unwrap());
        assert_eq!(bins, 0);
        let out = a.finish(&mut bins);
        assert!(!out.profile_available);
        assert_eq!(out.row.buy, r.buy);
        assert!(out.row.levels.is_empty());
    }

    #[test]
    fn simulated_24h_tiered_storage() {
        let root = std::env::temp_dir().join(format!("jackal-tier-stress-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let focus: Focus = Arc::new(Mutex::new(HashMap::new()));
        let mut t = TierStore::new(root.clone(), "b".repeat(32), focus).unwrap();
        let timer = Instant::now();
        for k in 0..1440 {
            let m = START + k * MINUTE;
            let rs = (0..260)
                .map(|i| {
                    fixture(
                        &if i == 0 {
                            "BTCUSDT".into()
                        } else {
                            format!("ALT{i}USDT")
                        },
                        m,
                        k * 24 + 1,
                        12,
                    )
                })
                .collect::<Vec<_>>();
            t.write(m, &rs, m + 65000).unwrap();
        }
        let stats = t.status();
        assert_eq!(stats["profile_capacity_drops"], 0);
        assert_eq!(stats["lanes"]["flow"]["written"], 288);
        assert_eq!(stats["lanes"]["profile"]["written"], 96);
        assert_eq!(stats["lanes"]["benchmark"]["written"], 1440);
        assert!(stats["total_bytes"].as_u64().unwrap() <= 600 * MIB);
        println!(
            "TIER_STRESS 1440 minutes 260 symbols 4492800 input levels elapsed_ms={} stats={stats}",
            timer.elapsed().as_millis()
        );
        drop(t);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dense_profile_pressure_preserves_flow_and_benchmark() {
        let root = std::env::temp_dir().join(format!("jackal-tier-dense-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let focus: Focus = Arc::new(Mutex::new(HashMap::new()));
        let mut t = TierStore::new(root.clone(), "c".repeat(32), focus).unwrap();
        let timer = Instant::now();
        for k in 0..15 {
            let m = START + k * MINUTE;
            let rs = (0..260)
                .map(|i| {
                    let mut r = fixture(
                        &if i == 0 {
                            "BTCUSDT".into()
                        } else {
                            format!("ALT{i}USDT")
                        },
                        m,
                        k * 768 + 1,
                        384,
                    );
                    let shift = k * 384;
                    for l in &mut r.levels {
                        l.0 += shift;
                    }
                    r.open += shift;
                    r.close += shift;
                    r.high += shift;
                    r.low += shift;
                    r.quote = r.levels.iter().map(|l| l.0 as u128 * (l.1 + l.2)).sum();
                    r
                })
                .collect::<Vec<_>>();
            t.write(m, &rs, m + 65000).unwrap();
        }
        let stats = t.status();
        assert_eq!(t.profile_drops, 0);
        assert!(t.profile_splits > 0);
        assert!(t.peak_bins <= PROFILE_BINS + BENCH_PROFILE_BINS);
        assert_eq!(files(&root, "benchmark").len(), 15);
        assert_eq!(files(&root, "flow").len(), 780);
        let p = files(&root, "profile");
        assert!(p.iter().all(|r| r["profile_available"] == true));
        assert_eq!(
            p.iter()
                .map(|r| r["row"]["levels"].as_array().unwrap().len())
                .sum::<usize>(),
            1_497_600
        );
        assert_eq!(
            p.iter()
                .map(|r| r["observed_minutes"].as_u64().unwrap())
                .sum::<u64>(),
            3_900
        );
        println!(
            "TIER_DENSE 1497600 input levels elapsed_ms={} stats={stats}",
            timer.elapsed().as_millis()
        );
        drop(t);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn partition_pressure_does_not_evict_benchmark() {
        let root =
            std::env::temp_dir().join(format!("jackal-tier-partition-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let focus: Focus = Arc::new(Mutex::new(HashMap::new()));
        let t = TierStore::new(root.clone(), "d".repeat(32), focus).unwrap();
        let old = root.join("profile").join(format!(
            "minute-{}-{}-000001.jsonl.gz",
            START - 15 * MINUTE,
            "e".repeat(32)
        ));
        fs::File::create(&old).unwrap().set_len(CAPS[1] - 1024).unwrap();
        // Rebuild store to observe sparse file in in-memory catalog index.
        drop(t);
        let focus: Focus = Arc::new(Mutex::new(HashMap::new()));
        let mut t = TierStore::new(root.clone(), "d".repeat(32), focus).unwrap();
        for k in 0..15 {
            let m = START + k * MINUTE;
            t.write(
                m,
                &[fixture("BTCUSDT", m, k * 4 + 1, 2), fixture("ALTUSDT", m, k * 4 + 1, 2)],
                m + 65000,
            )
            .unwrap();
        }
        assert!(!old.exists());
        let s = t.status();
        assert_eq!(s["lanes"]["profile"]["capacity_evictions"], 1);
        assert_eq!(s["lanes"]["benchmark"]["capacity_evictions"], 0);
        assert_eq!(files(&root, "benchmark").len(), 15);
        assert!(s["total_bytes"].as_u64().unwrap() <= 600 * MIB);
        drop(t);
        fs::remove_dir_all(root).unwrap();
    }
}
