//! Incremental priority sync engine with persistent HTTPS keep-alive pool,
//! latest-first recovery, Retry-After/backoff, independent shard progress,
//! interval-based gap tracking, and exact byte-budget enforcement.

use crate::{
    budget,
    config::{PluginConfig, ShardEndpoint, DAY_MS},
    db::{IngestOutcome, PluginDb},
};
use anyhow::{ensure, Context, Result};
use collector_proto::{
    framing::read_pack_stream, PullRange, PullRequest, PullTier, RangeStatus,
    V4ManifestFrame, HARD_PACK_PAYLOAD_BYTES, MAX_PACK_DURATION_MS, MINUTE_MS,
    SOFT_PACK_MAX_SEGMENTS, SOFT_PACK_PAYLOAD_BYTES,
};
use reqwest::{blocking::Client, header::RETRY_AFTER, redirect::Policy};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::HashSet,
    io::Read,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Hosted `POST /v4/pull` rejects bodies over 32 KiB (`pull_body_bound`).
/// Real segment IDs are ~134 chars, so the protocol's 256-ID count bound
/// serializes to ~35 KiB and always failed. Keep a 2x safety margin and
/// cap the serialized `exclude_ids` payload explicitly by bytes.
pub const MAX_PULL_BODY_BYTES: usize = 16 * 1024;
pub const MAX_EXCLUDE_SERIALIZED_BYTES: usize = 4 * 1024;
const MAX_EXCLUDE_IDS: usize = 256;

fn exclude_serialized_len(ids: &[String]) -> usize {
    ids.iter().map(|s| s.len() + 3).sum()
}

/// Drop oldest IDs until the serialized exclude list fits the byte budget.
fn trim_exclude_ids(ids: &mut Vec<String>) {
    while ids.len() > MAX_EXCLUDE_IDS || exclude_serialized_len(ids) > MAX_EXCLUDE_SERIALIZED_BYTES {
        if ids.is_empty() {
            break;
        }
        ids.remove(0);
    }
}

/// Clamp pull ranges to the server lane horizons from `/v4/status`
/// (`oldest_ms`..`newest_ms + cadence`). This eliminates empty pulls for
/// not-yet-sealed tails and for pre-retention history the server no longer
/// holds. Lanes absent from the horizon map keep their original ranges
/// (back-compat with mock servers).
fn clamp_ranges_to_horizons(
    ranges: Vec<PullRange>,
    horizons: &std::collections::HashMap<String, (Option<u64>, Option<u64>)>,
) -> Vec<PullRange> {
    let mut out = Vec::with_capacity(ranges.len());
    for r in ranges {
        let Some(&(oldest, newest)) = horizons.get(&r.lane) else {
            out.push(r);
            continue;
        };
        let Some(newest) = newest else { continue };
        let cadence = collector_proto::lane_cadence_ms(&r.lane).unwrap_or(MINUTE_MS);
        let start_ms = r.start_ms.max(oldest.unwrap_or(r.start_ms));
        let end_ms = r.end_ms.min(newest.saturating_add(cadence));
        if start_ms < end_ms {
            out.push(PullRange { start_ms, end_ms, ..r });
        }
    }
    out
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ShardSyncReport {
    pub shard: u8,
    pub reachable: bool,
    pub boot_id: Option<String>,
    pub segments_accepted: u32,
    pub segments_duplicate: u32,
    pub segments_evicted: u32,
    pub segments_deferred: u32,
    pub rows_ingested: u64,
    pub bytes_rx: u64,
    pub bytes_tx: u64,
    pub gaps_recorded: u32,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SyncCycleReport {
    pub ts_ms: u64,
    pub shards: Vec<ShardSyncReport>,
    pub daily_rollups_built: u64,
    pub retention_rows_pruned: u64,
    pub budget: budget::BudgetSnapshot,
    pub db_total_bytes: u64,
    pub db_wal_bytes: u64,
    pub db_free_bytes: u64,
}

pub struct SyncEngine {
    cfg: PluginConfig,
    client: Client,
    seq: u64,
    backoff_s: [u64; 2],
    next_eligible_ms: [u64; 2],
}

impl SyncEngine {
    pub fn new(cfg: PluginConfig) -> Result<Self> {
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(35))
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(90))
            .user_agent("openbot-collector-plugin/0.1")
            .build()
            .context("build persistent HTTP client")?;
        Ok(Self {
            cfg,
            client,
            seq: 0,
            backoff_s: [0, 0],
            next_eligible_ms: [0, 0],
        })
    }

    pub fn run_once(&mut self, db: &mut PluginDb, ts_ms: u64) -> Result<SyncCycleReport> {
        // Always prune BEFORE checking ceiling or writing new data (fixes V3 deadlock!).
        let pruned = db.run_retention(&self.cfg, ts_ms).unwrap_or(0);
        let mut reports = Vec::with_capacity(self.cfg.shards.len());
        let shards = self.cfg.shards.clone();
        for ep in &shards {
            // Independent shard progress: one unreachable shard never blocks the healthy shard.
            let rep = self.sync_shard(db, ep, ts_ms);
            reports.push(rep);
        }
        let daily = db.build_dirty_daily_rollups(ts_ms).unwrap_or(0);
        let snap = budget::snapshot(&db.conn, &self.cfg.bandwidth, ts_ms)?;
        let disk = db.disk_stats();
        Ok(SyncCycleReport {
            ts_ms,
            shards: reports,
            daily_rollups_built: daily,
            retention_rows_pruned: pruned,
            budget: snap,
            db_total_bytes: disk.total_bytes,
            db_wal_bytes: disk.wal_bytes,
            db_free_bytes: disk.free_bytes,
        })
    }

    pub fn run_daemon(&mut self, db: &mut PluginDb, stop: Arc<AtomicBool>) -> Result<()> {
        let poll = Duration::from_secs(self.cfg.poll_interval_s);
        // Scheduled-task launches have no visible stdout; also append each
        // cycle report next to the DB so failures are diagnosable later.
        let log_path = std::path::Path::new(&self.cfg.db_path)
            .parent()
            .map(|p| p.join("plugin_daemon.jsonl"));
        while !stop.load(Ordering::Relaxed) {
            let ts = now_ms();
            let rep = self.run_once(db, ts)?;
            if let Ok(line) = serde_json::to_string(&rep) {
                println!("{line}");
                if let Some(p) = &log_path {
                    use std::io::Write;
                    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(p) {
                        let _ = writeln!(f, "{line}");
                    }
                }
            }
            let slept_steps = poll.as_secs().max(1) * 4;
            for _ in 0..slept_steps {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        }
        let _ = db.checkpoint_if_needed(1);
        Ok(())
    }

    fn sync_shard(&mut self, db: &mut PluginDb, ep: &ShardEndpoint, ts_ms: u64) -> ShardSyncReport {
        let mut rep = ShardSyncReport {
            shard: ep.shard,
            ..Default::default()
        };
        if ts_ms < self.next_eligible_ms[ep.shard as usize] {
            rep.error = Some("backoff_active".into());
            return rep;
        }
        let token = match self.cfg.resolve_token(ep) {
            Ok(t) => t,
            Err(e) => {
                rep.error = Some(format!("{e:#}"));
                return rep;
            }
        };

        // 1. Fetch `/v4/status` (bounded, persistent connection).
        let snap_pre = match budget::snapshot(&db.conn, &self.cfg.bandwidth, ts_ms) {
            Ok(s) => s,
            Err(e) => {
                rep.error = Some(format!("{e:#}"));
                return rep;
            }
        };
        if snap_pre.hard_exceeded {
            rep.error = Some("budget_hard_limit".into());
            return rep;
        }
        let status_url = format!("{}/v4/status", ep.url.trim_end_matches('/'));
        let tx_est = 160u64 + status_url.len() as u64;
        let resp = match self
            .client
            .get(&status_url)
            .bearer_auth(&token)
            .header("Accept", "application/json")
            .send()
        {
            Ok(r) => r,
            Err(e) => {
                let _ = budget::record_transfer(
                    &db.conn,
                    ts_ms,
                    ep.shard,
                    "/v4/status",
                    tx_est,
                    0,
                    false,
                    None,
                    Some("connect_error"),
                );
                rep.bytes_tx += tx_est;
                self.bump_backoff(ep.shard, ts_ms, None);
                rep.error = Some(format!("status connect: {e}"));
                return rep;
            }
        };
        let code = resp.status().as_u16();
        let rx_hdr = estimate_header_bytes(resp.headers());
        let retry_after_s = parse_retry_after(resp.headers());
        let mut body = Vec::new();
        let read_ok = resp.take(2 * 1024 * 1024 + 1).read_to_end(&mut body).is_ok()
            && body.len() <= 2 * 1024 * 1024;
        let rx_total = rx_hdr + body.len() as u64;
        rep.bytes_tx += tx_est;
        rep.bytes_rx += rx_total;
        let ok = code == 200 && read_ok;
        let _ = budget::record_transfer(
            &db.conn,
            ts_ms,
            ep.shard,
            "/v4/status",
            tx_est,
            rx_total,
            ok,
            Some(code),
            if ok { None } else { Some("status_http_error") },
        );
        if code == 429 || code == 503 {
            self.bump_backoff(ep.shard, ts_ms, retry_after_s);
            rep.error = Some(format!("HTTP {code}"));
            return rep;
        }
        if !ok {
            if code == 401 || code == 403 {
                // Auth error: long backoff (5 min), avoid tight polling!
                self.next_eligible_ms[ep.shard as usize] = ts_ms + 300_000;
            } else {
                self.bump_backoff(ep.shard, ts_ms, retry_after_s);
            }
            rep.error = Some(format!("status HTTP {code}"));
            return rep;
        }
        self.backoff_s[ep.shard as usize] = 0;

        let status_json: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                rep.error = Some(format!("status JSON: {e}"));
                return rep;
            }
        };
        if status_json["shard"].as_u64() != Some(ep.shard as u64)
            || status_json["production_routable"].as_bool() != Some(false)
        {
            rep.error = Some("manifest shard/routable invariant failed".into());
            return rep;
        }
        rep.reachable = true;
        rep.boot_id = status_json["boot_id"].as_str().map(str::to_owned);

        // Halted / not-running host: do not issue pulls that can only return
        // empty packs. Back off this shard (other shard unaffected) and let
        // the retained catalog stay as-is until the host reports running.
        let phase = status_json["phase"].as_str().unwrap_or("");
        let report_age_ms = match (
            status_json["server_ms"].as_u64(),
            status_json["reported_ms"].as_u64(),
        ) {
            (Some(srv), Some(rep_ms)) => Some(srv.saturating_sub(rep_ms)),
            _ => None,
        };
        if phase == "halted" || report_age_ms.is_some_and(|a| a > 900_000) {
            self.next_eligible_ms[ep.shard as usize] = ts_ms + 300_000;
            let halt_reason = status_json["halt_reason"].as_str().unwrap_or("");
            rep.error = Some(format!(
                "host_not_running phase={phase} report_age_ms={}{}",
                report_age_ms.map(|a| a.to_string()).unwrap_or_else(|| "?".into()),
                if halt_reason.is_empty() {
                    String::new()
                } else {
                    format!(" halt_reason={}", &halt_reason[..halt_reason.len().min(160)])
                }
            ));
            return rep;
        }
        if !phase.is_empty() && phase != "running" {
            self.next_eligible_ms[ep.shard as usize] = ts_ms + 60_000;
            rep.error = Some(format!("host_not_running phase={phase}"));
            return rep;
        }

        // Lane horizons (oldest/newest retained segment starts) drive the
        // no-empty-pull clamping below.
        let mut horizons: std::collections::HashMap<String, (Option<u64>, Option<u64>)> =
            std::collections::HashMap::new();
        if let Some(arr) = status_json["lane_horizons"].as_array() {
            for h in arr {
                if let Some(lane) = h["lane"].as_str() {
                    horizons.insert(
                        lane.to_owned(),
                        (h["oldest_ms"].as_u64(), h["newest_ms"].as_u64()),
                    );
                }
            }
        }

        let allowed_symbols: Option<HashSet<String>> = status_json["assigned_symbols"]
            .as_array()
            .filter(|a| !a.is_empty())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            });

        // 2. Build priority pull plan (latest-first!):
        //    Priority A: Recent core window (default 6h, benchmark/flow/profile)
        //    Priority B: Older recoverable history up to local retention horizon (if budget allows)
        let warm_ms = self.cfg.warm_start_hours.saturating_mul(3_600_000);
        let recent_start = (ts_ms.saturating_sub(warm_ms)) / MINUTE_MS * MINUTE_MS;
        let end_ms = ((ts_ms / MINUTE_MS) + 1) * MINUTE_MS;

        let mut lanes = vec!["benchmark", "flow", "profile"];
        if self.cfg.focus_enabled {
            lanes.push("focus");
        }

        // Priority A: live/recent core (newest_first = true so latest data lands first!).
        for lane in &lanes {
            if ts_ms < self.next_eligible_ms[ep.shard as usize] {
                break; // a pull just backed this shard off; don't hammer other lanes
            }
            let missing = db
                .missing_windows(ep.shard, lane, recent_start, end_ms)
                .unwrap_or_else(|_| vec![(recent_start, end_ms)]);
            let ranges: Vec<PullRange> = missing
                .into_iter()
                .map(|(ms, me)| PullRange {
                    lane: (*lane).into(),
                    start_ms: ms,
                    end_ms: me,
                    boot_id: None,
                    newest_first: true,
                })
                .collect();
            // Skip ranges the server cannot have sealed data for (empty pulls).
            let mut ranges = clamp_ranges_to_horizons(ranges, &horizons);
            ranges.reverse();
            ranges.truncate(8);
            if ranges.is_empty() {
                continue;
            }
            // Ranges are already missing-only (computed from local receipts),
            // so no exclude list is sent; local dedup remains the backstop.
            let _ = self.execute_pull(
                db,
                ep,
                &token,
                ranges,
                Vec::new(),
                PullTier::Recent,
                true,
                allowed_symbols.as_ref(),
                ts_ms,
                &mut rep,
            );
        }

        // Priority B: older backfill within retention window (only if budget leaves core reserve!).
        let snap_mid = budget::snapshot(&db.conn, &self.cfg.bandwidth, ts_ms).ok();
        if snap_mid
            .as_ref()
            .is_some_and(|s| budget::max_allowed_payload(s, false, self.cfg.bandwidth.core_reserve_bytes).is_some())
        {
            for lane in ["flow", "profile", "benchmark"] {
                if ts_ms < self.next_eligible_ms[ep.shard as usize] {
                    break;
                }
                let hist_start = ts_ms
                    .saturating_sub(self.cfg.retention.age_ms_for_lane(lane).min(7 * DAY_MS))
                    / MINUTE_MS
                    * MINUTE_MS;
                if hist_start >= recent_start {
                    continue;
                }
                let missing = db
                    .missing_windows(ep.shard, lane, hist_start, recent_start)
                    .unwrap_or_default();
                let ranges: Vec<PullRange> = missing
                    .into_iter()
                    .map(|(ms, me)| PullRange {
                        lane: lane.into(),
                        start_ms: ms,
                        end_ms: me,
                        boot_id: None,
                        newest_first: true,
                    })
                    .collect();
                // Drop pre-retention history the server no longer holds;
                // after catch-up this leaves no ranges and no empty pulls.
                let mut ranges = clamp_ranges_to_horizons(ranges, &horizons);
                ranges.reverse();
                ranges.truncate(8);
                if ranges.is_empty() {
                    continue;
                }
                let _ = self.execute_pull(
                    db,
                    ep,
                    &token,
                    ranges,
                    Vec::new(),
                    PullTier::Backfill,
                    false,
                    allowed_symbols.as_ref(),
                    ts_ms,
                    &mut rep,
                );
            }
        }
        rep
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_pull(
        &mut self,
        db: &mut PluginDb,
        ep: &ShardEndpoint,
        token: &str,
        ranges: Vec<PullRange>,
        mut exclude_ids: Vec<String>,
        tier: PullTier,
        is_live_core: bool,
        allowed_symbols: Option<&HashSet<String>>,
        ts_ms: u64,
        rep: &mut ShardSyncReport,
    ) -> Result<()> {
        let max_packs = if is_live_core { 8usize } else { 4usize };
        let mut continuation: Option<collector_proto::PullCursor> = None;
        for _pack_idx in 0..max_packs {
            let snap = budget::snapshot(&db.conn, &self.cfg.bandwidth, ts_ms)?;
            let Some(allowed_bytes) =
                budget::max_allowed_payload(&snap, is_live_core, self.cfg.bandwidth.core_reserve_bytes)
            else {
                for r in &ranges {
                    let _ = db.record_gap(
                        ep.shard,
                        &r.lane,
                        r.start_ms,
                        r.end_ms,
                        "budget_deferred",
                        Some("24h_mobile_budget_guard"),
                        ts_ms,
                    );
                    rep.segments_deferred += 1;
                    rep.gaps_recorded += 1;
                }
                return Ok(());
            };
            let max_payload_bytes = SOFT_PACK_PAYLOAD_BYTES
                .min(allowed_bytes)
                .min(HARD_PACK_PAYLOAD_BYTES)
                .max(1);
            self.seq += 1;
            trim_exclude_ids(&mut exclude_ids);
            let mut pull_req = PullRequest {
                schema_version: 1,
                shard: ep.shard,
                request_id: format!("p-{ts_ms}-{}", self.seq),
                max_payload_bytes,
                max_segments: SOFT_PACK_MAX_SEGMENTS,
                max_duration_ms: MAX_PACK_DURATION_MS,
                tier,
                include_prior_boots: true,
                ranges: ranges.clone(),
                exclude_ids: exclude_ids.clone(),
                continuation: continuation.clone(),
            };
            // Hard guarantee: never send a body the hosted 32 KiB bound will
            // reject. Shed oldest exclude IDs (continuation + missing-only
            // ranges remain authoritative) until the serialized body fits.
            let mut req_bytes = serde_json::to_vec(&pull_req)?;
            while req_bytes.len() > MAX_PULL_BODY_BYTES && !pull_req.exclude_ids.is_empty() {
                pull_req.exclude_ids.remove(0);
                req_bytes = serde_json::to_vec(&pull_req)?;
            }
            if req_bytes.len() > MAX_PULL_BODY_BYTES {
                rep.error = Some(format!(
                    "pull request still oversized ({} bytes); not sent",
                    req_bytes.len()
                ));
                return Ok(());
            }
            let url = format!("{}/v4/pull", ep.url.trim_end_matches('/'));
            let tx_total = 220u64 + url.len() as u64 + req_bytes.len() as u64;
            rep.bytes_tx += tx_total;

            let resp = match self
                .client
                .post(&url)
                .bearer_auth(token)
                .header("Content-Type", "application/json")
                .body(req_bytes)
                .send()
            {
                Ok(r) => r,
                Err(e) => {
                    let _ = budget::record_transfer(
                        &db.conn,
                        ts_ms,
                        ep.shard,
                        "/v4/pull",
                        tx_total,
                        0,
                        false,
                        None,
                        Some("pull_connect_error"),
                    );
                    self.bump_backoff(ep.shard, ts_ms, None);
                    rep.error = Some(format!("pull connect: {e}"));
                    return Err(e.into());
                }
            };
            let code = resp.status().as_u16();
            let rx_hdr = estimate_header_bytes(resp.headers());
            let retry_after_s = parse_retry_after(resp.headers());
            if code != 200 {
                let mut err_body = Vec::new();
                let _ = resp.take(4096).read_to_end(&mut err_body);
                let rx_total = rx_hdr + err_body.len() as u64;
                rep.bytes_rx += rx_total;
                let _ = budget::record_transfer(
                    &db.conn,
                    ts_ms,
                    ep.shard,
                    "/v4/pull",
                    tx_total,
                    rx_total,
                    false,
                    Some(code),
                    Some("pull_http_error"),
                );
                // Surface the server error body (e.g. pull_body_bound) and
                // back off on every failure class so a deterministic bad
                // request cannot be retried every poll cycle at full size.
                if code == 401 || code == 403 {
                    self.next_eligible_ms[ep.shard as usize] = ts_ms + 300_000;
                } else {
                    self.bump_backoff(ep.shard, ts_ms, retry_after_s);
                }
                let err_text = String::from_utf8_lossy(&err_body);
                let err_text = err_text.trim();
                rep.error = Some(if err_text.is_empty() {
                    format!("pull HTTP {code}")
                } else {
                    format!("pull HTTP {code}: {}", &err_text[..err_text.len().min(200)])
                });
                return Ok(());
            }

            // Stream OBC4 frames directly with strict hard-budget cap on body bytes.
            let cap_reader = resp.take(allowed_bytes.saturating_add(256 * 1024) + 1);
            let outcome = read_pack_stream(&mut std::io::BufReader::with_capacity(64 * 1024, cap_reader));
            let rx_total = rx_hdr + outcome.wire_bytes;
            rep.bytes_rx += rx_total;
            let stream_ok = outcome.stream_error.is_none() && outcome.summary.is_some();
            let _ = budget::record_transfer(
                &db.conn,
                ts_ms,
                ep.shard,
                "/v4/pull",
                tx_total,
                rx_total,
                stream_ok,
                Some(200),
                outcome.stream_error.as_deref(),
            );

            if let Some(m) = &outcome.manifest {
                if let Err(e) = validate_manifest_frame(m, ep.shard) {
                    rep.error = Some(format!("manifest invalid: {e}"));
                    return Err(e);
                }
                let _ = db.store_manifest(m, &serde_json::to_string(m)?, ts_ms);
            }

            // Commit every completely verified segment individually (partial progress survives!).
            for (hdr, gz) in &outcome.segments {
                match db.ingest_segment(hdr, gz, allowed_symbols, now_ms()) {
                    Ok(IngestOutcome::Accepted { rows }) => {
                        rep.segments_accepted += 1;
                        rep.rows_ingested += rows as u64;
                        if exclude_ids.len() < MAX_EXCLUDE_IDS
                            && exclude_serialized_len(&exclude_ids) + hdr.id.len() + 3
                                <= MAX_EXCLUDE_SERIALIZED_BYTES
                        {
                            exclude_ids.push(hdr.id.clone());
                        }
                    }
                    Ok(IngestOutcome::Duplicate) => {
                        rep.segments_duplicate += 1;
                        if exclude_ids.len() < MAX_EXCLUDE_IDS
                            && exclude_serialized_len(&exclude_ids) + hdr.id.len() + 3
                                <= MAX_EXCLUDE_SERIALIZED_BYTES
                        {
                            exclude_ids.push(hdr.id.clone());
                        }
                    }
                    Err(e) => {
                        let _ = db.record_gap(
                            ep.shard,
                            &hdr.lane,
                            hdr.start_ms,
                            hdr.end_ms,
                            "corrupt_rejected",
                            Some(&format!("{e:#}")),
                            now_ms(),
                        );
                        rep.gaps_recorded += 1;
                        rep.error = Some(format!("segment rejected: {e:#}"));
                    }
                }
            }

            for err_frame in &outcome.errors {
                if err_frame.code == "evicted_mid_pack" {
                    rep.segments_evicted += 1;
                    if let (Some(lane), Some(s)) = (&err_frame.lane, err_frame.start_ms) {
                        let _ = db.record_gap(
                            ep.shard,
                            lane,
                            s,
                            s + collector_proto::lane_cadence_ms(lane).unwrap_or(MINUTE_MS),
                            "evicted_mid_pack",
                            Some(&err_frame.message),
                            ts_ms,
                        );
                        rep.gaps_recorded += 1;
                    }
                }
            }

            let mut next_cursor = None;
            if let Some(summary) = &outcome.summary {
                for ro in &summary.ranges {
                    match ro.status {
                        RangeStatus::Evicted => {
                            for m in &ro.missing_intervals {
                                let _ = db.record_gap(
                                    ep.shard,
                                    &ro.lane,
                                    m.start_ms,
                                    m.end_ms,
                                    "evicted_host",
                                    ro.evicted_reason.as_deref(),
                                    ts_ms,
                                );
                                rep.gaps_recorded += 1;
                            }
                        }
                        RangeStatus::Unavailable => {
                            for m in &ro.missing_intervals {
                                let _ = db.record_gap(
                                    ep.shard,
                                    &ro.lane,
                                    m.start_ms,
                                    m.end_ms,
                                    "server_unavailable",
                                    None,
                                    ts_ms,
                                );
                                rep.gaps_recorded += 1;
                            }
                        }
                        RangeStatus::Deferred => {
                            for m in &ro.missing_intervals {
                                let _ = db.record_gap(
                                    ep.shard,
                                    &ro.lane,
                                    m.start_ms,
                                    m.end_ms,
                                    "budget_deferred",
                                    ro.evicted_reason.as_deref(),
                                    ts_ms,
                                );
                                rep.segments_deferred += 1;
                                rep.gaps_recorded += 1;
                            }
                        }
                        RangeStatus::Partial => {
                            for m in &ro.missing_intervals {
                                let _ = db.record_gap(
                                    ep.shard,
                                    &ro.lane,
                                    m.start_ms,
                                    m.end_ms,
                                    "not_received",
                                    ro.evicted_reason.as_deref(),
                                    ts_ms,
                                );
                                rep.gaps_recorded += 1;
                            }
                        }
                        _ => {}
                    }
                }
                if summary.truncated && summary.continuation.is_some() && summary.segments_sent > 0 {
                    next_cursor = summary.continuation.clone();
                }
            }

            if let Some(err) = outcome.stream_error {
                rep.error = Some(err);
                break;
            }
            if let Some(cur) = next_cursor {
                continuation = Some(cur);
                // Pace gently to honor host 1 req / 200ms limit.
                std::thread::sleep(Duration::from_millis(220));
                continue;
            }
            break;
        }
        Ok(())
    }

    fn bump_backoff(&mut self, shard: u8, now_ms: u64, retry_after_s: Option<u64>) {
        let idx = shard as usize;
        let next = if let Some(ra) = retry_after_s {
            ra.clamp(1, 300)
        } else {
            let prev = self.backoff_s[idx];
            if prev == 0 {
                2
            } else {
                (prev * 2).min(120)
            }
        };
        // Deterministic small jitter based on timestamp to avoid synchronized herd spikes.
        let jitter_ms = (now_ms % 500) + 100;
        self.backoff_s[idx] = next;
        self.next_eligible_ms[idx] = now_ms + next * 1_000 + jitter_ms;
    }
}

fn validate_manifest_frame(m: &V4ManifestFrame, expected_shard: u8) -> Result<()> {
    ensure!(m.shard == expected_shard, "manifest shard mismatch");
    ensure!(!m.production_routable, "manifest must not be production_routable");
    Ok(())
}

fn estimate_header_bytes(headers: &reqwest::header::HeaderMap) -> u64 {
    let mut n = 32u64; // HTTP status line
    for (k, v) in headers {
        n += k.as_str().len() as u64 + v.as_bytes().len() as u64 + 4;
    }
    n
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}
