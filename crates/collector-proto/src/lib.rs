//! Shared versioned protocol for Hosted Collector V4 and Local Rust Plugin V1.
//!
//! Zero floating point arithmetic is used anywhere in this crate. Exact quantities,
//! quote volumes and price units are validated with checked integer arithmetic.

pub mod codec;
pub mod framing;

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MINUTE_MS: u64 = 60_000;
pub const FLOW_INTERVAL_MS: u64 = 5 * MINUTE_MS;
pub const PROFILE_INTERVAL_MS: u64 = 15 * MINUTE_MS;
pub const DAY_MS: u64 = 1_440 * MINUTE_MS;

pub const MAX_SEGMENT_COMPRESSED_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_SEGMENT_DECODED_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_SEGMENT_LINE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_SEGMENT_ROWS: usize = 1_024;
pub const MAX_RECORD_LEVELS: usize = 200_000;
pub const MAX_HEADER_BYTES: usize = 16_384;
pub const MAX_PULL_RANGES: usize = 16;
pub const SOFT_PACK_PAYLOAD_BYTES: u64 = 2 * 1024 * 1024;
pub const SOFT_PACK_MAX_SEGMENTS: u32 = 64;
pub const HARD_PACK_PAYLOAD_BYTES: u64 = MAX_SEGMENT_COMPRESSED_BYTES;
pub const MAX_PACK_DURATION_MS: u64 = 30_000;

pub const PROTOCOL_VERSION: u8 = 4;
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_MAGIC: [u8; 4] = *b"OBC4";
pub const SCHEMA_MANIFEST_V4: &str = "jackal-data-v4";
pub const SCHEMA_MANIFEST_V3: &str = "jackal-data-v1";
pub const CONTENT_TYPE_OBC4: &str = "application/x-openbot-obc4";

pub const LANES: [&str; 4] = ["flow", "profile", "benchmark", "focus"];

pub fn is_valid_lane(lane: &str) -> bool {
    LANES.contains(&lane)
}

pub fn is_valid_local_lane(lane: &str) -> bool {
    is_valid_lane(lane) || lane == "daily"
}

pub fn lane_cadence_ms(lane: &str) -> Option<u64> {
    match lane {
        "flow" => Some(FLOW_INTERVAL_MS),
        "profile" => Some(PROFILE_INTERVAL_MS),
        "benchmark" | "focus" => Some(MINUTE_MS),
        "daily" => Some(DAY_MS),
        _ => None,
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn is_hex_len(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn is_valid_boot_id(boot_id: &str) -> bool {
    is_hex_len(boot_id, 32)
}

pub fn is_valid_sha256(digest: &str) -> bool {
    is_hex_len(digest, 64)
}

pub fn is_valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.chars().count() <= 64
        && symbol
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

/// Explicit quality classifications preserved across host and plugin.
/// Row absence is never treated as zero activity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualityStatus {
    Complete,
    ObservedContiguous,
    VerifiedZeroTrade,
    Partial,
    Missing,
    Stale,
    Quarantined,
    Unknown,
    Evicted,
    Correction,
}

impl QualityStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::ObservedContiguous => "observed_contiguous",
            Self::VerifiedZeroTrade => "verified_zero_trade",
            Self::Partial => "partial",
            Self::Missing => "missing",
            Self::Stale => "stale",
            Self::Quarantined => "quarantined",
            Self::Unknown => "unknown",
            Self::Evicted => "evicted",
            Self::Correction => "correction",
        }
    }

    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Unknown),
            1 => Some(Self::ObservedContiguous),
            2 => Some(Self::Complete),
            3 => Some(Self::VerifiedZeroTrade),
            4 => Some(Self::Partial),
            5 => Some(Self::Missing),
            6 => Some(Self::Stale),
            7 => Some(Self::Quarantined),
            8 => Some(Self::Evicted),
            9 => Some(Self::Correction),
            _ => None,
        }
    }

    pub fn to_code(self) -> u8 {
        match self {
            Self::Unknown => 0,
            Self::ObservedContiguous => 1,
            Self::Complete => 2,
            Self::VerifiedZeroTrade => 3,
            Self::Partial => 4,
            Self::Missing => 5,
            Self::Stale => 6,
            Self::Quarantined => 7,
            Self::Evicted => 8,
            Self::Correction => 9,
        }
    }

    pub fn from_row_str(s: &str) -> Result<Self> {
        match s {
            "complete" => Ok(Self::Complete),
            "observed_contiguous" | "observed_contiguous_not_reconciled" => {
                Ok(Self::ObservedContiguous)
            }
            "verified_zero_trade" => Ok(Self::VerifiedZeroTrade),
            "partial" => Ok(Self::Partial),
            "missing" => Ok(Self::Missing),
            "stale" => Ok(Self::Stale),
            "quarantined" => Ok(Self::Quarantined),
            "unknown" => Ok(Self::Unknown),
            "evicted" => Ok(Self::Evicted),
            "correction" => Ok(Self::Correction),
            _ => anyhow::bail!("unknown quality status: {s}"),
        }
    }
}

/// Unique immutable identity of a sealed segment across shards, boots, lanes,
/// pressure fragments, deterministic symbol splits, and correction revisions.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SegmentKey {
    pub shard: u8,
    pub boot_id: String,
    pub lane: String,
    pub start_ms: u64,
    pub part: u16,
    pub revision: u16,
}

impl SegmentKey {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.shard <= 1, "invalid shard {}", self.shard);
        ensure!(is_valid_boot_id(&self.boot_id), "invalid boot_id");
        ensure!(is_valid_local_lane(&self.lane), "invalid lane {}", self.lane);
        ensure!(self.start_ms % MINUTE_MS == 0, "segment start not minute-aligned");
        Ok(())
    }
}

/// Half-open UTC millisecond interval [start_ms, end_ms).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimeInterval {
    pub start_ms: u64,
    pub end_ms: u64,
}

impl TimeInterval {
    pub fn new(start_ms: u64, end_ms: u64) -> Result<Self> {
        ensure!(end_ms > start_ms, "interval end_ms must exceed start_ms");
        Ok(Self { start_ms, end_ms })
    }
}

/// Parsed fields of either a V3-compatible filename:
///   `minute-{start:13}-{boot:32}-{seq:6}-{sha256:64}.jsonl.gz`
/// or a V4 multi-part/revision filename:
///   `seg-{start:13}-{end:13}-{boot:32}-p{part:02}r{rev:02}-{seq:6}-{sha256:64}.jsonl.gz`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedSegmentId {
    pub start_ms: u64,
    pub end_ms: Option<u64>,
    pub boot_id: String,
    pub part: u16,
    pub revision: u16,
    pub seq: u64,
    pub sha256: String,
    pub is_v4_name: bool,
}

pub fn parse_segment_id(id: &str) -> Option<ParsedSegmentId> {
    if id.len() > 220 || !id.ends_with(".jsonl.gz") {
        return None;
    }
    if let Some(body) = id.strip_prefix("minute-").and_then(|s| s.strip_suffix(".jsonl.gz")) {
        let mut it = body.split('-');
        let start = it.next()?;
        let boot = it.next()?;
        let seq = it.next()?;
        let hash = it.next()?;
        if it.next().is_some()
            || start.len() != 13
            || seq.len() != 6
            || !is_valid_boot_id(boot)
            || !is_valid_sha256(hash)
            || !start.bytes().all(|b| b.is_ascii_digit())
            || !seq.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        return Some(ParsedSegmentId {
            start_ms: start.parse().ok()?,
            end_ms: None,
            boot_id: boot.to_ascii_lowercase(),
            part: 0,
            revision: 0,
            seq: seq.parse().ok()?,
            sha256: hash.to_ascii_lowercase(),
            is_v4_name: false,
        });
    }
    if let Some(body) = id.strip_prefix("seg-").and_then(|s| s.strip_suffix(".jsonl.gz")) {
        let mut it = body.split('-');
        let start = it.next()?;
        let end = it.next()?;
        let boot = it.next()?;
        let pr = it.next()?;
        let seq = it.next()?;
        let hash = it.next()?;
        if it.next().is_some()
            || start.len() != 13
            || end.len() != 13
            || seq.len() != 6
            || !is_valid_boot_id(boot)
            || !is_valid_sha256(hash)
            || !start.bytes().all(|b| b.is_ascii_digit())
            || !end.bytes().all(|b| b.is_ascii_digit())
            || !seq.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let rest = pr.strip_prefix('p')?;
        let (p_str, r_str) = rest.split_once('r')?;
        if p_str.len() != 2
            || r_str.len() != 2
            || !p_str.bytes().all(|b| b.is_ascii_digit())
            || !r_str.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let start_ms: u64 = start.parse().ok()?;
        let end_ms: u64 = end.parse().ok()?;
        if end_ms <= start_ms {
            return None;
        }
        return Some(ParsedSegmentId {
            start_ms,
            end_ms: Some(end_ms),
            boot_id: boot.to_ascii_lowercase(),
            part: p_str.parse().ok()?,
            revision: r_str.parse().ok()?,
            seq: seq.parse().ok()?,
            sha256: hash.to_ascii_lowercase(),
            is_v4_name: true,
        });
    }
    None
}

pub fn format_v3_segment_id(start_ms: u64, boot_id: &str, seq: u64, sha256: &str) -> String {
    format!("minute-{start_ms:013}-{boot_id}-{seq:06}-{sha256}.jsonl.gz")
}

pub fn format_v4_segment_id(
    start_ms: u64,
    end_ms: u64,
    boot_id: &str,
    part: u16,
    revision: u16,
    seq: u64,
    sha256: &str,
) -> String {
    format!(
        "seg-{start_ms:013}-{end_ms:013}-{boot_id}-p{part:02}r{revision:02}-{seq:06}-{sha256}.jsonl.gz"
    )
}

/// Exact V3/V4 4-tuple price level: `(price_units, buy_qty_units, sell_qty_units, agg_count)`.
/// `agg_count` counts Binance `aggTrade` messages, NOT individual fills.
pub type PriceLevel = (u64, u128, u128, u64);

/// Wire row inside immutable JSONL.GZ segments. Backwards-compatible with V3 rows;
/// new V4 fields use `#[serde(default)]` so existing V3 fixtures validate unchanged.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireRow {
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
    pub levels: Vec<PriceLevel>,
    /// Declared order-entry PRICE_FILTER.tickSize expressed in `10^-price_scale` units.
    /// Zero in legacy V3 rows implies `order_tick_units == tick_units`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_tick_units: Option<u64>,
    /// Number of aggTrade messages in this row whose exact execution price was NOT a
    /// multiple of `order_tick_units` (never rounded or coerced).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub off_order_tick_count: u64,
    /// Metadata epoch active when this row was accumulated.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub metadata_epoch: u32,
    /// Host socket receipt timestamps for latency & skew diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_recv_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_recv_ms: Option<u64>,
    /// True only when live socket continuity proved zero trades occurred in this window.
    #[serde(default, skip_serializing_if = "is_false")]
    pub verified_zero_activity: bool,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}
fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_false(v: &bool) -> bool {
    !*v
}

/// Wire record envelope written one per line in `.jsonl.gz` segments.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireRecord {
    pub interval_ms: u64,
    pub observed_minutes: u32,
    pub profile_available: bool,
    pub row: WireRow,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub part: u16,
    #[serde(default = "default_one_u16", skip_serializing_if = "is_one_u16")]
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
fn default_one_u16() -> u16 {
    1
}

/// Strictly validate a single `WireRecord` for lane, interval bounds, exact integer
/// types, OHLC bounds, and full 4-tuple `(buy, sell, quote, count)` conservation.
pub fn validate_wire_record(
    rec: &WireRecord,
    lane: &str,
    expected_start_ms: u64,
    allowed_symbols: Option<&std::collections::HashSet<String>>,
) -> Result<()> {
    let cadence = lane_cadence_ms(lane).context("unsupported lane")?;
    let r = &rec.row;
    ensure!(is_valid_symbol(&r.symbol), "invalid symbol");
    if let Some(syms) = allowed_symbols {
        ensure!(syms.contains(&r.symbol), "symbol outside shard assignment");
    }
    ensure!(
        r.minute_ms == expected_start_ms && expected_start_ms % MINUTE_MS == 0,
        "window start mismatch"
    );
    if lane == "profile" {
        ensure!(
            rec.interval_ms >= MINUTE_MS
                && rec.interval_ms <= PROFILE_INTERVAL_MS
                && rec.interval_ms % MINUTE_MS == 0
                && expected_start_ms.saturating_add(rec.interval_ms)
                    <= (expected_start_ms / PROFILE_INTERVAL_MS + 1) * PROFILE_INTERVAL_MS,
            "profile fragment bounds"
        );
    } else {
        ensure!(
            rec.interval_ms == cadence && expected_start_ms % rec.interval_ms == 0,
            "window interval mismatch"
        );
    }
    let expected_minutes = (rec.interval_ms / MINUTE_MS) as u32;
    let q = QualityStatus::from_row_str(&r.quality)?;
    ensure!(
        r.price_scale <= 16 && r.qty_scale <= 16 && r.tick_units > 0,
        "invalid numeric scale/tick"
    );
    if let Some(ot) = r.order_tick_units {
        ensure!(ot > 0, "order_tick_units must be positive");
    }
    if r.verified_zero_activity {
        ensure!(
            q == QualityStatus::VerifiedZeroTrade
                && r.count == 0
                && r.buy == 0
                && r.sell == 0
                && r.quote == 0
                && r.levels.is_empty(),
            "invalid verified_zero_activity record"
        );
        return Ok(());
    }
    ensure!(
        rec.observed_minutes >= 1 && rec.observed_minutes <= expected_minutes,
        "observed_minutes out of bounds"
    );
    ensure!(
        q != QualityStatus::ObservedContiguous || rec.observed_minutes == expected_minutes,
        "false completeness on observed_contiguous"
    );
    ensure!(
        q != QualityStatus::Complete || rec.observed_minutes == expected_minutes,
        "false completeness on complete"
    );
    ensure!(r.count > 0 && r.first_id <= r.last_id, "invalid count or id range");
    ensure!(
        r.off_order_tick_count <= r.count,
        "off_order_tick_count exceeds count"
    );
    ensure!(
        r.low <= r.open.min(r.close) && r.open.max(r.close) <= r.high,
        "OHLC bounds violation"
    );
    ensure!(
        r.open_ms >= expected_start_ms
            && r.close_ms >= r.open_ms
            && r.close_ms < expected_start_ms.saturating_add(rec.interval_ms),
        "event timestamp bounds violation"
    );
    ensure!(
        lane != "flow" || !rec.profile_available,
        "flow lane cannot carry profile"
    );
    ensure!(
        r.levels.len() <= MAX_RECORD_LEVELS,
        "price levels exceed cap"
    );
    if rec.profile_available {
        ensure!(!r.levels.is_empty(), "profile_available true but levels empty");
        let (mut buy, mut sell, mut quote, mut count) = (0u128, 0u128, 0u128, 0u64);
        let mut last_p = 0u64;
        for &(p, b, s, n) in &r.levels {
            let vol = b.checked_add(s).context("level volume overflow")?;
            ensure!(
                p > last_p && p % r.tick_units == 0 && vol > 0 && n > 0,
                "invalid price level tuple"
            );
            last_p = p;
            buy = buy.checked_add(b).context("buy overflow")?;
            sell = sell.checked_add(s).context("sell overflow")?;
            let qv = (p as u128).checked_mul(vol).context("quote mul overflow")?;
            quote = quote.checked_add(qv).context("quote add overflow")?;
            count = count.checked_add(n).context("count overflow")?;
        }
        ensure!(
            (buy, sell, quote, count) == (r.buy, r.sell, r.quote, r.count),
            "4-tuple conservation mismatch"
        );
        ensure!(
            r.levels.first().is_some_and(|l| l.0 == r.low)
                && r.levels.last().is_some_and(|l| l.0 == r.high),
            "price extremes mismatch"
        );
    } else {
        ensure!(
            r.levels.is_empty(),
            "profile_available false but levels non-empty"
        );
    }
    Ok(())
}

/// Request sent to `POST /v4/pull`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequest {
    pub schema_version: u8,
    pub shard: u8,
    pub request_id: String,
    #[serde(default = "default_soft_bytes")]
    pub max_payload_bytes: u64,
    #[serde(default = "default_soft_segments")]
    pub max_segments: u32,
    #[serde(default = "default_max_duration")]
    pub max_duration_ms: u64,
    #[serde(default)]
    pub tier: PullTier,
    #[serde(default)]
    pub include_prior_boots: bool,
    pub ranges: Vec<PullRange>,
    /// Segment identities already held locally (bounded) to avoid re-sending within a page.
    #[serde(default)]
    pub exclude_ids: Vec<String>,
    #[serde(default)]
    pub continuation: Option<PullCursor>,
}

fn default_soft_bytes() -> u64 {
    SOFT_PACK_PAYLOAD_BYTES
}
fn default_soft_segments() -> u32 {
    SOFT_PACK_MAX_SEGMENTS
}
fn default_max_duration() -> u64 {
    MAX_PACK_DURATION_MS
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullTier {
    #[default]
    Recent,
    Recovery,
    Backfill,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRange {
    pub lane: String,
    pub start_ms: u64,
    pub end_ms: u64,
    /// Optional boot filter; `None` matches current (and prior if `include_prior_boots`).
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub newest_first: bool,
}

impl PullRequest {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema_version == 1, "unsupported pull schema_version");
        ensure!(self.shard <= 1, "invalid shard");
        ensure!(
            !self.request_id.is_empty() && self.request_id.len() <= 64,
            "invalid request_id"
        );
        ensure!(
            (1..=HARD_PACK_PAYLOAD_BYTES).contains(&self.max_payload_bytes),
            "max_payload_bytes out of bounds"
        );
        ensure!(
            (1..=256).contains(&self.max_segments),
            "max_segments out of bounds"
        );
        ensure!(
            (1_000..=MAX_PACK_DURATION_MS).contains(&self.max_duration_ms),
            "max_duration_ms out of bounds"
        );
        ensure!(
            !self.ranges.is_empty() && self.ranges.len() <= MAX_PULL_RANGES,
            "ranges count out of bounds"
        );
        ensure!(self.exclude_ids.len() <= 256, "exclude_ids bound exceeded");
        // The hosted endpoint rejects serialized bodies over 32 KiB before
        // parsing. 256 real segment IDs (~134 chars each) exceed that, so
        // also bound the estimated serialized size (conservative overhead
        // per range/field) to keep count-valid requests body-valid too.
        let est_body = 512usize
            + self.ranges.len() * 192
            + self.exclude_ids.iter().map(|s| s.len() + 3).sum::<usize>();
        ensure!(
            est_body <= 32 * 1024,
            "pull request estimated body size {est_body} exceeds 32768-byte hosted bound"
        );
        for r in &self.ranges {
            ensure!(is_valid_lane(&r.lane), "invalid range lane");
            ensure!(r.end_ms > r.start_ms, "invalid range bounds");
            if let Some(b) = &r.boot_id {
                ensure!(is_valid_boot_id(b), "invalid range boot_id");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullCursor {
    pub catalog_generation: u64,
    pub range_index: usize,
    pub after_id: String,
    pub newest_first: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeOutcome {
    pub lane: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub status: RangeStatus,
    pub matched_segments: u32,
    pub sent_segments: u32,
    pub evicted_before_fetch: u32,
    #[serde(default)]
    pub missing_intervals: Vec<TimeInterval>,
    #[serde(default)]
    pub evicted_reason: Option<String>,
    #[serde(default)]
    pub oldest_retained_ms: Option<u64>,
    #[serde(default)]
    pub newest_retained_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeStatus {
    Satisfied,
    Partial,
    Unavailable,
    Evicted,
    Deferred,
    Unknown,
}

/// Manifest summary frame emitted at start of `POST /v4/pull`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct V4ManifestFrame {
    pub schema: String,
    pub shard: u8,
    pub boot_id: String,
    pub phase: String,
    pub universe_sha256: String,
    pub shard_sha256: String,
    pub universe_count: usize,
    pub assigned_count: usize,
    pub metadata_epoch: u32,
    pub catalog_generation: u64,
    pub server_ms: u64,
    pub reported_ms: Option<u64>,
    pub production_routable: bool,
    pub available_boots: Vec<String>,
    pub lane_horizons: Vec<LaneHorizon>,
    pub host_state: HostPressureState,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostPressureState {
    #[default]
    Normal,
    Constrained,
    Degraded,
    Recovery,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneHorizon {
    pub lane: String,
    pub retained_segments: u64,
    pub bytes: u64,
    pub oldest_ms: Option<u64>,
    pub newest_ms: Option<u64>,
    pub oldest_evicted_through_ms: Option<u64>,
    pub eviction_reason: Option<String>,
    pub age_evictions: u64,
    pub capacity_evictions: u64,
    pub free_space_evictions: u64,
    pub prior_boot_segments: u64,
}

/// Segment metadata header preceding exact original gzip bytes in `OBC4`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct V4SegmentHeader {
    pub id: String,
    pub shard: u8,
    pub boot_id: String,
    pub lane: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub interval_ms: u64,
    pub symbol_partition: u16,
    pub part: u16,
    pub expected_parts: u16,
    pub revision: u16,
    pub seq: u64,
    pub schema_version: u16,
    pub metadata_epoch: u32,
    pub compression: String,
    pub compressed_bytes: u64,
    pub sha256: String,
    pub row_count: u32,
    pub seal_ms: u64,
    pub publish_ms: u64,
    pub quality: QualityStatus,
    pub has_off_tick_prices: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes_sha256: Option<String>,
}

impl V4SegmentHeader {
    pub fn key(&self) -> SegmentKey {
        SegmentKey {
            shard: self.shard,
            boot_id: self.boot_id.clone(),
            lane: self.lane.clone(),
            start_ms: self.start_ms,
            part: self.part,
            revision: self.revision,
        }
    }

    pub fn validate(&self, expected_payload_len: u64) -> Result<()> {
        self.key().validate()?;
        ensure!(self.end_ms > self.start_ms, "invalid segment end_ms");
        ensure!(
            self.interval_ms == self.end_ms - self.start_ms,
            "interval_ms mismatch"
        );
        ensure!(self.expected_parts >= 1 && self.part < self.expected_parts, "invalid part bounds");
        ensure!(self.compression == "gzip", "unsupported compression {}", self.compression);
        ensure!(is_valid_sha256(&self.sha256), "invalid sha256");
        ensure!(
            self.compressed_bytes > 0
                && self.compressed_bytes <= MAX_SEGMENT_COMPRESSED_BYTES
                && self.compressed_bytes == expected_payload_len,
            "compressed_bytes mismatch"
        );
        let parsed = parse_segment_id(&self.id).context("invalid segment id")?;
        ensure!(
            parsed.boot_id == self.boot_id
                && parsed.start_ms == self.start_ms
                && parsed.sha256 == self.sha256
                && parsed.part == self.part
                && parsed.revision == self.revision,
            "segment id contradicts header metadata"
        );
        Ok(())
    }
}

/// Terminal batch completion marker emitted at end of `POST /v4/pull`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct V4SummaryFrame {
    pub request_id: String,
    pub shard: u8,
    pub catalog_generation: u64,
    pub segments_sent: u32,
    pub payload_bytes_sent: u64,
    pub frame_bytes_sent: u64,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub continuation: Option<PullCursor>,
    pub ranges: Vec<RangeOutcome>,
    pub server_ms: u64,
    pub host_state: HostPressureState,
    pub retry_after_ms: Option<u64>,
}

/// Explicit error frame inside `OBC4` stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct V4ErrorFrame {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
    #[serde(default)]
    pub segment_id: Option<String>,
    #[serde(default)]
    pub lane: Option<String>,
    #[serde(default)]
    pub start_ms: Option<u64>,
}

/// Exact decimal-safe string helper for JS-safe consumers / diagnostic JSON.
pub fn u128_to_exact_string(v: u128) -> String {
    v.to_string()
}

/// Parse strictly non-negative decimal integer string into `u128`.
pub fn parse_exact_u128(s: &str) -> Result<u128> {
    ensure!(!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()), "invalid decimal u128");
    s.parse::<u128>().context("u128 overflow")
}
