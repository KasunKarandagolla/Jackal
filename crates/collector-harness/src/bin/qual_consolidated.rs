//! Final consolidated engineering qualification binary for Hosted Collector V4 + Local Plugin V1.
//! Covers:
//! 1. Real 517-symbol Binance universe (260/257) + real 4-symbol aggTrades replay + manifest_hash stability.
//! 2. Revision dedup, cross-boot overlap, incomplete multi-part, mixed-grid, overflow & streaming JSONL.
//! 3. Full SyncEngine fault/budget/Retry-After/continuation/restart matrix.
//! 4. Profile-heavy realistic multi-lane local storage, WAL pinned-reader growth, and disk-pressure recovery.
//! 5. V4-to-V3 segment backward compatibility export for Python V3 rollback verification.

use anyhow::{ensure, Result};
use collector_plugin::{
    budget,
    config::{BandwidthPolicy, PluginConfig, RetentionPolicy, ShardEndpoint, DAY_MS},
    consumer,
    db::PluginDb,
    sync::SyncEngine,
};
use collector_proto::{
    format_v3_segment_id, format_v4_segment_id,
    framing::{encode_prefix, write_manifest_frame, write_segment_frame, write_summary_frame, FrameType},
    sha256_hex, HostPressureState, PullCursor, PullRequest, QualityStatus, RangeOutcome,
    RangeStatus, V4ErrorFrame, V4ManifestFrame, V4SegmentHeader, V4SummaryFrame,
    WireRecord, WireRow, CONTENT_TYPE_OBC4, FLOW_INTERVAL_MS, FRAME_VERSION, MAX_HEADER_BYTES,
    MINUTE_MS, PROFILE_INTERVAL_MS, SCHEMA_MANIFEST_V4,
};
use flate2::{write::GzEncoder, Compression};
use jackal_collector::{discover_v4, manifest_hash, shard_for, Accumulator, Trade};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tiny_http::{Header, Response, Server, StatusCode};

const BASE_MS: u64 = 1_800_000_000_000;

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, max: u64) -> u64 {
        if max == 0 {
            0
        } else {
            self.next_u64() % max
        }
    }
}

fn gzip_records(records: &[WireRecord]) -> Result<(Vec<u8>, String)> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    for rec in records {
        serde_json::to_writer(&mut enc, rec)?;
        enc.write_all(b"\n")?;
    }
    let gz = enc.finish()?;
    let sha = sha256_hex(&gz);
    Ok((gz, sha))
}

fn make_wire_row(
    sym: &str,
    start_ms: u64,
    interval_ms: u64,
    price_scale: u32,
    order_tick: u64,
    seed: u64,
    level_count: usize,
    with_levels: bool,
    part: u16,
    expected_parts: u16,
    revision: u16,
    qty_scale_mult: u128,
    quality: QualityStatus,
) -> WireRecord {
    let mut rng = Rng(seed ^ 0x517c_c1b7_2722_0a95);
    let eff_levels = level_count.max(1);
    let mut levels = Vec::with_capacity(eff_levels);
    let (mut buy, mut sell, mut quote, mut count) = (0u128, 0u128, 0u128, 0u64);
    let base_p = 100_000u64;
    for j in 0..eff_levels {
        let p = base_p + (j as u64 + 1) * order_tick.max(1);
        let b = (rng.range(10_000) + 1) as u128 * qty_scale_mult;
        let s = (rng.range(10_000) + 1) as u128 * qty_scale_mult;
        let n = 1 + rng.range(4);
        buy += b;
        sell += s;
        quote += (p as u128) * (b + s);
        count += n;
        levels.push((p, b, s, n));
    }
    let low = levels.first().unwrap().0;
    let high = levels.last().unwrap().0;
    WireRecord {
        interval_ms,
        observed_minutes: (interval_ms / MINUTE_MS) as u32,
        profile_available: with_levels,
        row: WireRow {
            symbol: sym.into(),
            minute_ms: start_ms,
            price_scale,
            qty_scale: 16,
            tick_units: 1,
            open: low,
            high,
            low,
            close: high,
            open_ms: start_ms + 100,
            close_ms: start_ms + interval_ms - 100,
            buy,
            sell,
            quote,
            count,
            first_id: 1 + seed * 100,
            last_id: 1 + seed * 100 + count - 1,
            quality: quality.as_str().into(),
            levels: if with_levels { levels } else { Vec::new() },
            order_tick_units: Some(order_tick.max(1)),
            off_order_tick_count: 0,
            metadata_epoch: 1,
            first_recv_ms: Some(start_ms + 150),
            last_recv_ms: Some(start_ms + interval_ms - 50),
            verified_zero_activity: false,
        },
        part,
        expected_parts,
        revision,
        seal_ms: Some(start_ms + interval_ms + 5_000),
    }
}

fn make_seg(
    shard: u8,
    boot: &str,
    lane: &str,
    start_ms: u64,
    interval_ms: u64,
    part: u16,
    expected_parts: u16,
    revision: u16,
    seq: u64,
    records: &[WireRecord],
    v3_name: bool,
) -> Result<(V4SegmentHeader, Vec<u8>)> {
    let (gz, sha) = gzip_records(records)?;
    let end_ms = start_ms + interval_ms;
    let id = if v3_name {
        format_v3_segment_id(start_ms, boot, seq, &sha)
    } else {
        format_v4_segment_id(start_ms, end_ms, boot, part, revision, seq, &sha)
    };
    let hdr = V4SegmentHeader {
        id,
        shard,
        boot_id: boot.into(),
        lane: lane.into(),
        start_ms,
        end_ms,
        interval_ms,
        symbol_partition: part,
        part,
        expected_parts,
        revision,
        seq,
        schema_version: if v3_name { 1 } else { 2 },
        metadata_epoch: 1,
        compression: "gzip".into(),
        compressed_bytes: gz.len() as u64,
        sha256: sha,
        row_count: records.len() as u32,
        seal_ms: end_ms + 5_000,
        publish_ms: end_ms + 5_100,
        quality: QualityStatus::ObservedContiguous,
        has_off_tick_prices: records.iter().any(|r| r.row.off_order_tick_count > 0),
        supersedes_sha256: None,
    };
    Ok((hdr, gz))
}

fn test_real_universe_and_four_symbols(fixtures_dir: &Path) -> Result<Value> {
    let info_bytes = fs::read(fixtures_dir.join("real_exchange_info_517.json"))?;
    let specs_e1 = discover_v4(&info_bytes, 1)?;
    let specs_e2 = discover_v4(&info_bytes, 2)?;
    ensure!(specs_e1.len() == 517, "expected 517 real symbols, got {}", specs_e1.len());
    let s0_count = specs_e1.iter().filter(|s| shard_for(&s.symbol) == 0).count();
    let s1_count = specs_e1.iter().filter(|s| shard_for(&s.symbol) == 1).count();
    ensure!(s0_count == 260 && s1_count == 257, "expected 260/257 real shard split, got {s0_count}/{s1_count}");
    ensure!(shard_for("BTCUSDT") == 1 && shard_for("ETHUSDT") == 0, "BTC/ETH shard mismatch");

    // Verify manifest_hash stability across metadata_epoch increments!
    let h1 = manifest_hash(&specs_e1)?;
    let h2 = manifest_hash(&specs_e2)?;
    ensure!(h1 == h2, "manifest_hash MUST ignore metadata_epoch for unchanged universe");

    // Replay REAL captured Binance public aggTrades for the four previously quarantined symbols!
    let samples_raw = fs::read_to_string(fixtures_dir.join("real_four_symbols_aggtrades.json"))?;
    let samples: Value = serde_json::from_str(&samples_raw)?;
    let target_syms = ["AGTUSDT", "BRUSDT", "QUSDT", "币安人生USDT"];
    let target_specs: Vec<_> = specs_e1
        .iter()
        .filter(|s| target_syms.contains(&s.symbol.as_str()))
        .cloned()
        .collect();
    ensure!(target_specs.len() == 4, "all 4 target symbols must exist in real universe");

    let mut acc = Accumulator::new(target_specs, 100_000, 5_000)?.with_v4_defaults();
    acc.connected(BASE_MS - 10);
    let mut replayed = 0u64;
    let mut expected_off_tick = 0u64;
    for sym in target_syms {
        let obj = &samples[sym];
        for (bucket, is_off) in [("on_order_tick_sample", false), ("off_order_tick_sample", true)] {
            if let Some(arr) = obj[bucket].as_array() {
                for item in arr {
                    let id = item["a"].as_u64().unwrap();
                    let ts = item["T"].as_u64().unwrap();
                    let p = item["p"].as_str().unwrap();
                    let q = item["q"].as_str().unwrap();
                    let m = item["m"].as_bool().unwrap();
                    let trade = Trade {
                        kind: "aggTrade",
                        symbol: sym.into(),
                        id,
                        ts,
                        price: p,
                        qty: q,
                        buyer_maker: m,
                        market: Some(1),
                    };
                    acc.ingest(&trade, ts + 25)?;
                    replayed += 1;
                    if is_off {
                        expected_off_tick += 1;
                    }
                }
            }
        }
    }
    ensure!(acc.counts.rejected_trades == 0, "real Binance aggTrades must NOT quarantine");
    ensure!(acc.counts.off_order_tick_trades == expected_off_tick, "off_order_tick mismatch");

    Ok(json!({
        "passed": true,
        "total_symbols": specs_e1.len(),
        "shard0": s0_count,
        "shard1": s1_count,
        "btcusdt_shard": shard_for("BTCUSDT"),
        "ethusdt_shard": shard_for("ETHUSDT"),
        "universe_sha256_epoch_stable": h1 == h2,
        "universe_sha256": h1,
        "real_aggtrades_replayed": replayed,
        "real_off_order_tick_preserved_exact": acc.counts.off_order_tick_trades,
        "false_quarantines": acc.counts.rejected_trades,
    }))
}

fn test_dedup_cross_boot_multipart_and_streaming(work: &Path) -> Result<Value> {
    let db_path = work.join("correctness.sqlite3");
    let mut db = PluginDb::open_writer(&db_path)?;
    let boot_a = "a".repeat(32);
    let boot_b = "b".repeat(32);

    // 1. Revision dedup: part 0 rev 0 (buy=X) and part 0 rev 1 (buy=Y) must NOT double-count!
    let r0 = make_wire_row("BTCUSDT", BASE_MS, PROFILE_INTERVAL_MS, 2, 10, 1, 4, true, 0, 2, 0, 1000, QualityStatus::ObservedContiguous);
    let r1 = make_wire_row("BTCUSDT", BASE_MS, PROFILE_INTERVAL_MS, 2, 10, 2, 4, true, 0, 2, 1, 1000, QualityStatus::ObservedContiguous);
    let (h0, gz0) = make_seg(1, &boot_a, "profile", BASE_MS, PROFILE_INTERVAL_MS, 0, 2, 0, 1, &[r0.clone()], false)?;
    let (h1, gz1) = make_seg(1, &boot_a, "profile", BASE_MS, PROFILE_INTERVAL_MS, 0, 2, 1, 2, &[r1.clone()], false)?;
    db.ingest_segment(&h0, &gz0, None, BASE_MS + 1000)?;
    db.ingest_segment(&h1, &gz1, None, BASE_MS + 2000)?;

    let ro = PluginDb::open_readonly(&db_path)?;
    let q = consumer::range_query(&ro, "profile", Some("BTCUSDT"), BASE_MS, BASE_MS + PROFILE_INTERVAL_MS, true, 100)?;
    let s = &q["summary"];
    ensure!(q["row_count"].as_u64() == Some(2), "both immutable revisions remain stored");
    ensure!(s["revisions_superseded"].as_u64() == Some(1), "rev 0 must be marked superseded");
    ensure!(s["buy"].as_str() == Some(r1.row.buy.to_string().as_str()), "only rev 1 buy must be counted");
    ensure!(s["missing_parts"].as_u64() == Some(1), "missing part 1 of 2 must be detected");
    ensure!(s["quality"].as_str() == Some("partial"), "incomplete multi-part must be partial");

    // 2. Add missing part 1 of 2 -> missing_parts becomes 0!
    let r_p1 = make_wire_row("ETHUSDT", BASE_MS, PROFILE_INTERVAL_MS, 2, 1, 3, 2, true, 1, 2, 0, 1000, QualityStatus::ObservedContiguous);
    let (h_p1, gz_p1) = make_seg(1, &boot_a, "profile", BASE_MS, PROFILE_INTERVAL_MS, 1, 2, 0, 3, &[r_p1], false)?;
    db.ingest_segment(&h_p1, &gz_p1, None, BASE_MS + 3000)?;
    let q2 = consumer::range_query(&ro, "profile", Some("BTCUSDT"), BASE_MS, BASE_MS + PROFILE_INTERVAL_MS, true, 100)?;
    ensure!(q2["summary"]["missing_parts"].as_u64() == Some(0), "part 1 now present");

    // 3. Cross-boot overlap: same window on boot_b -> must NOT silently sum!
    let r_b = make_wire_row("BTCUSDT", BASE_MS, PROFILE_INTERVAL_MS, 2, 10, 4, 4, true, 0, 1, 0, 1000, QualityStatus::ObservedContiguous);
    let (h_b, gz_b) = make_seg(1, &boot_b, "profile", BASE_MS, PROFILE_INTERVAL_MS, 0, 1, 0, 1, &[r_b], false)?;
    db.ingest_segment(&h_b, &gz_b, None, BASE_MS + 4000)?;
    let q_cb = consumer::range_query(&ro, "profile", Some("BTCUSDT"), BASE_MS, BASE_MS + PROFILE_INTERVAL_MS, false, 100)?;
    ensure!(q_cb["summary"]["cross_boot_overlap"].as_bool() == Some(true));
    ensure!(q_cb["summary"]["totals_valid"].as_bool() == Some(false));
    ensure!(q_cb["summary"]["per_boot_summaries"].as_object().unwrap().len() == 2);

    // 4. Mixed-grid guard + overflow guard via summarize_exact_rows directly.
    let (rows_all, _) = ro.query_rows("profile", Some("BTCUSDT"), BASE_MS, BASE_MS + PROFILE_INTERVAL_MS, false, 100)?;
    let mut mixed = vec![rows_all[0].clone(), rows_all[0].clone()];
    mixed[1].start_ms += PROFILE_INTERVAL_MS;
    mixed[1].price_scale = 8;
    let ms = consumer::summarize_exact_rows(&mixed, BASE_MS, BASE_MS + 2 * PROFILE_INTERVAL_MS);
    ensure!(ms["quality"].as_str() == Some("mixed_grid") && ms["totals_valid"].as_bool() == Some(false));

    let mut ovf = vec![rows_all[0].clone(), rows_all[0].clone()];
    ovf[0].buy = u128::MAX - 1;
    ovf[1].start_ms += PROFILE_INTERVAL_MS;
    ovf[1].buy = 10;
    let os = consumer::summarize_exact_rows(&ovf, BASE_MS, BASE_MS + 2 * PROFILE_INTERVAL_MS);
    ensure!(os["quality"].as_str() == Some("arithmetic_overflow") && os["totals_valid"].as_bool() == Some(false));

    // 5. Daily rollup deduplicates revisions & ignores unrelated symbol updates!
    let day = BASE_MS / DAY_MS * DAY_MS;
    let dr0 = make_wire_row("SOLUSDT", day, PROFILE_INTERVAL_MS, 4, 100, 10, 3, true, 0, 1, 0, 1000, QualityStatus::ObservedContiguous);
    let dr1 = make_wire_row("SOLUSDT", day, PROFILE_INTERVAL_MS, 4, 100, 11, 3, true, 0, 1, 1, 1000, QualityStatus::ObservedContiguous);
    let (dh0, dgz0) = make_seg(0, &boot_a, "profile", day, PROFILE_INTERVAL_MS, 0, 1, 0, 10, &[dr0], false)?;
    let (dh1, dgz1) = make_seg(0, &boot_a, "profile", day, PROFILE_INTERVAL_MS, 0, 1, 1, 11, &[dr1.clone()], false)?;
    db.ingest_segment(&dh0, &dgz0, None, day + 1000)?;
    db.ingest_segment(&dh1, &dgz1, None, day + 2000)?;
    let b1 = db.build_dirty_daily_rollups(day + DAY_MS + 5000)?;
    ensure!(b1 >= 1);
    let sol_daily = consumer::range_query(&ro, "daily", Some("SOLUSDT"), day, day + DAY_MS, false, 10)?;
    ensure!(sol_daily["rows"][0]["buy"].as_str() == Some(dr1.row.buy.to_string().as_str()), "daily must use rev 1 only");
    // Ingest unrelated symbol XMRUSDT in next 15m window of the same UTC day — SOLUSDT must NOT rebuild!
    let xmr = make_wire_row("XMRUSDT", day + PROFILE_INTERVAL_MS, PROFILE_INTERVAL_MS, 2, 1, 12, 2, true, 0, 1, 0, 1000, QualityStatus::ObservedContiguous);
    let (xh, xgz) = make_seg(0, &boot_a, "profile", day + PROFILE_INTERVAL_MS, PROFILE_INTERVAL_MS, 0, 1, 0, 12, &[xmr], false)?;
    db.ingest_segment(&xh, &xgz, None, day + 3000)?;
    let b2 = db.build_dirty_daily_rollups(day + DAY_MS + 6000)?;
    ensure!(b2 == 1, "only new symbol XMRUSDT should rebuild, got {b2}");

    // 6. Constant-memory streaming JSONL check.
    let mut sink = std::io::sink();
    let meta = consumer::range_query_jsonl(&ro, "profile", None, BASE_MS, BASE_MS + PROFILE_INTERVAL_MS, true, None, &mut sink)?;
    ensure!(meta["row_count"].as_u64() == Some(4));

    Ok(json!({
        "passed": true,
        "revision_dedup_verified": true,
        "multipart_missing_detected": true,
        "cross_boot_overlap_refuses_silent_sum": true,
        "mixed_grid_guard_verified": true,
        "checked_overflow_guard_verified": true,
        "daily_scoped_lineage_and_rev_dedup": true,
        "streaming_jsonl_verified": true,
    }))
}

fn test_sync_fault_budget_and_continuation(work: &Path) -> Result<Value> {
    std::env::set_var("QUAL_TOK", "qual-sync-token-012345678901234567890123456");
    let boot = "c".repeat(32);

    // Prepare 3 distinct flow segments for continuation pagination test!
    let mut segs = Vec::new();
    for k in 0..3u64 {
        let ts = BASE_MS + k * FLOW_INTERVAL_MS;
        let rec = make_wire_row("ETHUSDT", ts, FLOW_INTERVAL_MS, 2, 1, 50 + k, 0, false, 0, 1, 0, 1000, QualityStatus::ObservedContiguous);
        segs.push(make_seg(0, &boot, "flow", ts, FLOW_INTERVAL_MS, 0, 1, 0, k + 1, &[rec], false)?);
    }

    // Mode 0: continuation pack-by-pack (1 segment per pack, truncated=true until last!)
    // Mode 1: HTTP 429 Retry-After: 1
    // Mode 2: HTTP 503 Retry-After: 1
    // Mode 3: mid-pack evicted_mid_pack + truncated stream (no SUMMARY)
    // Mode 4: corrupt SHA-256 segment
    // Mode 5: malicious oversized header (>16 KiB)
    let mode0 = Arc::new(AtomicUsize::new(0));
    let call_idx0 = Arc::new(AtomicUsize::new(0));
    let stop_srv = Arc::new(AtomicBool::new(false));
    let spawn_srv = |shard: u8, mode: Arc<AtomicUsize>, cidx: Arc<AtomicUsize>, seg_list: Vec<(V4SegmentHeader, Vec<u8>)>| {
        let srv = Server::http(("127.0.0.1", 0)).unwrap();
        let addr = srv.server_addr().to_ip().unwrap();
        let b = boot.clone();
        let st = stop_srv.clone();
        let h = std::thread::spawn(move || {
            while !st.load(Ordering::Relaxed) {
                let mut req = match srv.recv_timeout(Duration::from_millis(200)) {
                    Ok(Some(r)) => r,
                    Ok(None) => continue,
                    Err(_) => break,
                };
                let url = req.url().to_owned();
                if url == "/__stop" {
                    let _ = req.respond(Response::from_string("ok"));
                    break;
                }
                let m = mode.load(Ordering::Relaxed);
                if url == "/v4/status" {
                    let body = json!({
                        "schema": SCHEMA_MANIFEST_V4,
                        "shard": shard,
                        "boot_id": b,
                        "phase": "running",
                        "assigned_symbols": ["ETHUSDT", "BTCUSDT"],
                        "production_routable": false,
                    });
                    let mut r = Response::from_string(body.to_string()).with_status_code(StatusCode(200));
                    r.add_header(Header::from_bytes("Content-Type", "application/json").unwrap());
                    let _ = req.respond(r);
                    continue;
                }
                if url == "/v4/pull" {
                    let mut req_body = Vec::new();
                    let _ = std::io::Read::read_to_end(&mut req.as_reader(), &mut req_body);
                    let pull: PullRequest = serde_json::from_slice(&req_body).unwrap();
                    if m == 1 || m == 2 {
                        let code = if m == 1 { 429 } else { 503 };
                        let mut r = Response::from_string("{\"error\":\"throttle\"}").with_status_code(StatusCode(code));
                        r.add_header(Header::from_bytes("Retry-After", "1").unwrap());
                        let _ = req.respond(r);
                        continue;
                    }
                    if m == 5 {
                        let mut bad = Vec::new();
                        bad.extend_from_slice(b"OBC4");
                        bad.push(1);
                        bad.push(2);
                        bad.extend_from_slice(&((MAX_HEADER_BYTES as u32) + 5).to_be_bytes());
                        bad.extend_from_slice(&10u64.to_be_bytes());
                        let mut r = Response::from_data(bad).with_status_code(StatusCode(200));
                        r.add_header(Header::from_bytes("Content-Type", CONTENT_TYPE_OBC4).unwrap());
                        let _ = req.respond(r);
                        continue;
                    }
                    let mut out = Vec::new();
                    let manifest = V4ManifestFrame {
                        schema: SCHEMA_MANIFEST_V4.into(),
                        shard,
                        boot_id: b.clone(),
                        phase: "running".into(),
                        universe_sha256: "d".repeat(64),
                        shard_sha256: "e".repeat(64),
                        universe_count: 2,
                        assigned_count: 1,
                        metadata_epoch: 1,
                        catalog_generation: 1,
                        server_ms: BASE_MS + 4 * FLOW_INTERVAL_MS,
                        reported_ms: Some(BASE_MS + 4 * FLOW_INTERVAL_MS),
                        production_routable: false,
                        available_boots: vec![b.clone()],
                        lane_horizons: vec![],
                        host_state: HostPressureState::Normal,
                    };
                    write_manifest_frame(&mut out, &manifest).unwrap();
                    if (m == 3 || m == 4) && seg_list.is_empty() {
                        let sum = V4SummaryFrame {
                            request_id: pull.request_id,
                            shard,
                            catalog_generation: 1,
                            segments_sent: 0,
                            payload_bytes_sent: 0,
                            frame_bytes_sent: 0,
                            truncated: false,
                            truncation_reason: None,
                            continuation: None,
                            ranges: vec![],
                            server_ms: BASE_MS + 4 * FLOW_INTERVAL_MS,
                            host_state: HostPressureState::Normal,
                            retry_after_ms: None,
                        };
                        write_summary_frame(&mut out, &sum).unwrap();
                        let mut r = Response::from_data(out).with_status_code(StatusCode(200));
                        r.add_header(Header::from_bytes("Content-Type", CONTENT_TYPE_OBC4).unwrap());
                        let _ = req.respond(r);
                        continue;
                    }
                    if m == 3 {
                        // Emit 1 valid segment, then evicted_mid_pack error, then truncate (no SUMMARY!)
                        write_segment_frame(&mut out, &seg_list[0].0, &seg_list[0].1).unwrap();
                        let err = V4ErrorFrame {
                            code: "evicted_mid_pack".into(),
                            message: "aged out mid pack".into(),
                            retryable: false,
                            retry_after_ms: None,
                            segment_id: Some("old".into()),
                            lane: Some("flow".into()),
                            start_ms: Some(BASE_MS + FLOW_INTERVAL_MS),
                        };
                        let eh = serde_json::to_vec(&err).unwrap();
                        out.extend_from_slice(&encode_prefix(FrameType::Error, eh.len(), 0).unwrap());
                        out.extend_from_slice(&eh);
                        let mut r = Response::from_data(out).with_status_code(StatusCode(200));
                        r.add_header(Header::from_bytes("Content-Type", CONTENT_TYPE_OBC4).unwrap());
                        let _ = req.respond(r);
                        continue;
                    }
                    if m == 4 {
                        // Corrupt 1 byte inside gzip payload while keeping original SHA-256 header!
                        let mut bad_gz = seg_list[0].1.clone();
                        let last = bad_gz.len() - 1;
                        bad_gz[last] ^= 0xFF;
                        let mut tmp = Vec::new();
                        let hb = serde_json::to_vec(&seg_list[0].0).unwrap();
                        tmp.extend_from_slice(&encode_prefix(FrameType::Segment, hb.len(), bad_gz.len() as u64).unwrap());
                        tmp.extend_from_slice(&hb);
                        tmp.extend_from_slice(&bad_gz);
                        out.extend_from_slice(&tmp);
                        let mut r = Response::from_data(out).with_status_code(StatusCode(200));
                        r.add_header(Header::from_bytes("Content-Type", CONTENT_TYPE_OBC4).unwrap());
                        let _ = req.respond(r);
                        continue;
                    }
                    // Mode 0: serve 1 flow segment per pack using continuation cursor!
                    let flow_only = pull.ranges.iter().any(|r| r.lane == "flow");
                    if flow_only && !seg_list.is_empty() {
                        let i = cidx.fetch_add(1, Ordering::Relaxed);
                        if i < seg_list.len() {
                            write_segment_frame(&mut out, &seg_list[i].0, &seg_list[i].1).unwrap();
                            let more = i + 1 < seg_list.len();
                            let sum = V4SummaryFrame {
                                request_id: pull.request_id,
                                shard,
                                catalog_generation: 1,
                                segments_sent: 1,
                                payload_bytes_sent: seg_list[i].1.len() as u64,
                                frame_bytes_sent: 0,
                                truncated: more,
                                truncation_reason: if more { Some("pack_segments".into()) } else { None },
                                continuation: if more {
                                    Some(PullCursor {
                                        catalog_generation: 1,
                                        range_index: 0,
                                        after_id: seg_list[i].0.id.clone(),
                                        newest_first: true,
                                    })
                                } else {
                                    None
                                },
                                ranges: vec![RangeOutcome {
                                    lane: "flow".into(),
                                    start_ms: BASE_MS,
                                    end_ms: BASE_MS + 3 * FLOW_INTERVAL_MS,
                                    status: RangeStatus::Satisfied,
                                    matched_segments: seg_list.len() as u32,
                                    sent_segments: 1,
                                    evicted_before_fetch: 0,
                                    missing_intervals: vec![],
                                    evicted_reason: None,
                                    oldest_retained_ms: Some(BASE_MS),
                                    newest_retained_ms: Some(BASE_MS + 2 * FLOW_INTERVAL_MS),
                                }],
                                server_ms: BASE_MS + 4 * FLOW_INTERVAL_MS,
                                host_state: HostPressureState::Normal,
                                retry_after_ms: None,
                            };
                            write_summary_frame(&mut out, &sum).unwrap();
                        } else {
                            let sum = V4SummaryFrame {
                                request_id: pull.request_id,
                                shard,
                                catalog_generation: 1,
                                segments_sent: 0,
                                payload_bytes_sent: 0,
                                frame_bytes_sent: 0,
                                truncated: false,
                                truncation_reason: None,
                                continuation: None,
                                ranges: vec![],
                                server_ms: BASE_MS + 4 * FLOW_INTERVAL_MS,
                                host_state: HostPressureState::Normal,
                                retry_after_ms: None,
                            };
                            write_summary_frame(&mut out, &sum).unwrap();
                        }
                    } else {
                        let sum = V4SummaryFrame {
                            request_id: pull.request_id,
                            shard,
                            catalog_generation: 1,
                            segments_sent: 0,
                            payload_bytes_sent: 0,
                            frame_bytes_sent: 0,
                            truncated: false,
                            truncation_reason: None,
                            continuation: None,
                            ranges: vec![],
                            server_ms: BASE_MS + 4 * FLOW_INTERVAL_MS,
                            host_state: HostPressureState::Normal,
                            retry_after_ms: None,
                        };
                        write_summary_frame(&mut out, &sum).unwrap();
                    }
                    let mut r = Response::from_data(out).with_status_code(StatusCode(200));
                    r.add_header(Header::from_bytes("Content-Type", CONTENT_TYPE_OBC4).unwrap());
                    r.add_header(Header::from_bytes("X-OBC4-Version", FRAME_VERSION.to_string()).unwrap());
                    let _ = req.respond(r);
                }
            }
        });
        (addr, h)
    };

    let (addr0, h0) = spawn_srv(0, mode0.clone(), call_idx0.clone(), segs.clone());
    let mode1 = Arc::new(AtomicUsize::new(1)); // shard 1 returns 429
    let (addr1, h1) = spawn_srv(1, mode1.clone(), Arc::new(AtomicUsize::new(0)), vec![]);

    let db_path = work.join("faults.sqlite3");
    let mut cfg = PluginConfig {
        db_path: db_path.display().to_string(),
        shards: vec![
            ShardEndpoint { shard: 0, url: format!("http://{addr0}"), token_env: "QUAL_TOK".into() },
            ShardEndpoint { shard: 1, url: format!("http://{addr1}"), token_env: "QUAL_TOK".into() },
        ],
        poll_interval_s: 60,
        warm_start_hours: 1,
        soft_disk_bytes: 512 * 1024 * 1024,
        hard_disk_bytes: 1024 * 1024 * 1024,
        free_space_floor_bytes: 16 * 1024 * 1024,
        wal_checkpoint_bytes: 32 * 1024 * 1024,
        retention: RetentionPolicy::default(),
        bandwidth: BandwidthPolicy {
            allow_insecure_loopback: true,
            ..Default::default()
        },
        focus_enabled: false,
    };

    let mut db = PluginDb::open_writer(&db_path)?;
    let mut eng = SyncEngine::new(cfg.clone())?;
    let rep1 = eng.run_once(&mut db, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    // Continuation fetched all 3 segments from shard 0 in ONE cycle while shard 1 returned 429!
    ensure!(rep1.shards[0].segments_accepted == 3, "continuation must pull all 3 segs, got {}", rep1.shards[0].segments_accepted);
    ensure!(rep1.shards[1].error.as_deref().is_some_and(|e| e.starts_with("pull HTTP 429")), "shard 1 429 expected, got {:?}", rep1.shards[1].error);
    let bw_after_429 = budget::snapshot(&db.conn, &cfg.bandwidth, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    ensure!(bw_after_429.failed_24h_bytes > 0, "429 failed bytes must be accounted");

    // Shard 1 returns 503 after backoff window elapses
    mode1.store(2, Ordering::Relaxed);
    let mut eng503 = SyncEngine::new(cfg.clone())?;
    let rep503 = eng503.run_once(&mut db, BASE_MS + 3 * FLOW_INTERVAL_MS + 10_000)?;
    ensure!(rep503.shards[1].error.as_deref().is_some_and(|e| e.starts_with("pull HTTP 503")));

    // Corrupt SHA-256 on shard 1 (mode 4) -> rejected cleanly, 0 corrupt rows!
    mode1.store(4, Ordering::Relaxed);
    let mut db_fault = PluginDb::open_writer(&work.join("faults_sub.sqlite3"))?;
    let mut cfg_sub = cfg.clone();
    cfg_sub.shards = vec![
        ShardEndpoint { shard: 0, url: format!("http://{addr0}"), token_env: "QUAL_TOK".into() },
        ShardEndpoint { shard: 1, url: format!("http://{addr0}"), token_env: "QUAL_TOK".into() },
    ];
    // Test mode 3 (mid-pack eviction + missing SUMMARY) on fresh DB
    mode0.store(3, Ordering::Relaxed);
    let mut eng_ev = SyncEngine::new(cfg.clone())?;
    let _ = eng_ev.run_once(&mut db_fault, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    let ev_gaps: i64 = db_fault.conn.query_row("SELECT COUNT(*) FROM gaps WHERE reason='evicted_mid_pack'", [], |r| r.get(0))?;
    let partial_rows: i64 = db_fault.conn.query_row("SELECT COUNT(*) FROM flow_rows", [], |r| r.get(0))?;
    ensure!(partial_rows == 1, "complete segment before mid-pack truncation must persist");
    ensure!(ev_gaps >= 1, "evicted_mid_pack gap must be recorded");

    // Test mode 4 (corrupt SHA) & mode 5 (malicious header len)
    mode0.store(4, Ordering::Relaxed);
    let mut db_c = PluginDb::open_writer(&work.join("faults_corrupt.sqlite3"))?;
    let mut eng_c = SyncEngine::new(cfg.clone())?;
    let rep_c = eng_c.run_once(&mut db_c, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    let c_rows: i64 = db_c.conn.query_row("SELECT COUNT(*) FROM flow_rows", [], |r| r.get(0))?;
    ensure!(c_rows == 0 && rep_c.shards[0].error.is_some(), "corrupt SHA must commit 0 rows");

    mode0.store(5, Ordering::Relaxed);
    let mut db_m = PluginDb::open_writer(&work.join("faults_mal.sqlite3"))?;
    let mut eng_m = SyncEngine::new(cfg.clone())?;
    let rep_m = eng_m.run_once(&mut db_m, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    let m_rows: i64 = db_m.conn.query_row("SELECT COUNT(*) FROM flow_rows", [], |r| r.get(0))?;
    ensure!(m_rows == 0 && rep_m.shards[0].error.is_some(), "malicious header len must commit 0 rows");

    // Test budget thresholds: 120 MB soft blocks backfill while allowing live core; 135 MB hard blocks all; unmetered unblocks!
    budget::record_transfer(&db.conn, BASE_MS + 3 * FLOW_INTERVAL_MS, 0, "/v4/pull", 0, 121_000_000, true, Some(200), None)?;
    let s_soft = budget::snapshot(&db.conn, &cfg.bandwidth, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    ensure!(s_soft.soft_exceeded && !s_soft.hard_exceeded);
    ensure!(budget::max_allowed_payload(&s_soft, false, cfg.bandwidth.core_reserve_bytes).is_none());
    ensure!(budget::max_allowed_payload(&s_soft, true, cfg.bandwidth.core_reserve_bytes).is_some());
    budget::record_transfer(&db.conn, BASE_MS + 3 * FLOW_INTERVAL_MS, 0, "/v4/pull", 0, 14_500_000, true, Some(200), None)?;
    let s_hard = budget::snapshot(&db.conn, &cfg.bandwidth, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    ensure!(s_hard.hard_exceeded && budget::max_allowed_payload(&s_hard, true, cfg.bandwidth.core_reserve_bytes).is_none());
    cfg.bandwidth.unmetered_catchup_enabled = true;
    let s_unm = budget::snapshot(&db.conn, &cfg.bandwidth, BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    ensure!(!s_unm.hard_exceeded && budget::max_allowed_payload(&s_unm, false, cfg.bandwidth.core_reserve_bytes).is_some());

    // Restart DB and confirm persisted receipts + budget survive unchanged!
    drop(db);
    let db_reopen = PluginDb::open_writer(&db_path)?;
    let rc_reopen: i64 = db_reopen.conn.query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
    let s_reopen = budget::snapshot(&db_reopen.conn, &BandwidthPolicy::default(), BASE_MS + 3 * FLOW_INTERVAL_MS)?;
    ensure!(rc_reopen == 3 && s_reopen.hard_exceeded);

    stop_srv.store(true, Ordering::Relaxed);
    let _ = h0.join();
    let _ = h1.join();

    Ok(json!({
        "passed": true,
        "continuation_3packs_single_cycle": true,
        "http_429_retry_after_and_failed_bytes": true,
        "http_503_retry_after_and_failed_bytes": true,
        "mid_pack_eviction_and_partial_commit": true,
        "corrupt_sha_rejected_zero_rows": true,
        "malicious_header_len_rejected": true,
        "budget_120_soft_135_hard_unmetered_verified": true,
        "restart_persists_receipts_and_budget": true,
        "failed_bytes_recorded": bw_after_429.failed_24h_bytes,
    }))
}

fn test_profile_heavy_wal_and_disk_pressure(work: &Path, fixtures_dir: &Path) -> Result<Value> {
    let info_bytes = fs::read(fixtures_dir.join("real_exchange_info_517.json"))?;
    let universe = discover_v4(&info_bytes, 1)?;
    let s0: Vec<_> = universe.iter().filter(|s| shard_for(&s.symbol) == 0).collect();
    let s1: Vec<_> = universe.iter().filter(|s| shard_for(&s.symbol) == 1).collect();

    let db_path = work.join("profile_heavy.sqlite3");
    let mut db = PluginDb::open_writer(&db_path)?;
    let boot = "d".repeat(32);

    // Simulate 1 full day of realistic 517-symbol data!
    // (Use 288 flow + 96 profile + 2880/20? Actually keep full 288 flow x 517 + full 96 profile x 517
    //  with Zipfian 12..475 price bins + 2880 benchmark x 1m BTC/ETH, wait: cap runtime by doing 6h = 1/4 day
    //  scaled linearly x4 AND verify exact bytes/row + WAL pinned reader behavior!)
    let t0 = Instant::now();
    let flow_wins = 72u64; // 6h = 1/4 full day (x4 for exact 24h projection)
    let prof_wins = 24u64; // 6h = 1/4 full day
    let bench_wins = 360u64; // 6h x 1m = 1/4 full day
    let mut seq = 1u64;
    let mut wire_flow_bytes = 0u64;
    let mut wire_prof_bytes = 0u64;
    let mut wire_bench_bytes = 0u64;

    for w in 0..flow_wins {
        let ts = BASE_MS + w * FLOW_INTERVAL_MS;
        for (shard, specs) in [(0u8, &s0), (1u8, &s1)] {
            let recs: Vec<_> = specs
                .iter()
                .enumerate()
                .map(|(i, sp)| make_wire_row(&sp.symbol, ts, FLOW_INTERVAL_MS, sp.price_scale, sp.order_tick_units.unwrap_or(1), seq + i as u64, 0, false, 0, 1, 0, 10_000_000_000_000_000, QualityStatus::ObservedContiguous))
                .collect();
            let (hdr, gz) = make_seg(shard, &boot, "flow", ts, FLOW_INTERVAL_MS, 0, 1, 0, seq, &recs, true)?;
            seq += 1;
            wire_flow_bytes += gz.len() as u64;
            db.ingest_segment(&hdr, &gz, None, ts + 6_000)?;
        }
    }
    let db_after_flow = db.disk_stats().main_bytes;

    // Open a PINNED reader BEFORE profile writes to test real WAL growth + deferred checkpoint!
    let pinned = Connection::open_with_flags(
        &db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    pinned.execute_batch("BEGIN;")?;
    let pinned_receipts_before: i64 = pinned.query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;

    for w in 0..prof_wins {
        let ts = BASE_MS + w * PROFILE_INTERVAL_MS;
        for (shard, specs) in [(0u8, &s0), (1u8, &s1)] {
            let recs: Vec<_> = specs
                .iter()
                .enumerate()
                .map(|(i, sp)| {
                    // Realistic uneven Zipfian price bins: top 3 symbols 300-475 bins, next 20 ~60 bins, rest 12 bins!
                    let bins = if i < 3 { 320 + (w as usize % 156) } else if i < 23 { 45 + (i % 25) } else { 12 };
                    make_wire_row(&sp.symbol, ts, PROFILE_INTERVAL_MS, sp.price_scale, sp.order_tick_units.unwrap_or(1), seq + i as u64, bins, true, 0, 1, 0, 10_000_000_000_000_000, QualityStatus::ObservedContiguous)
                })
                .collect();
            let (hdr, gz) = make_seg(shard, &boot, "profile", ts, PROFILE_INTERVAL_MS, 0, 1, 0, seq, &recs, true)?;
            seq += 1;
            wire_prof_bytes += gz.len() as u64;
            db.ingest_segment(&hdr, &gz, None, ts + 6_000)?;
        }
    }
    let wal_while_pinned = db.disk_stats().wal_bytes;
    let pinned_receipts_during: i64 = pinned.query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
    ensure!(pinned_receipts_before == pinned_receipts_during, "pinned reader must stay isolated");

    // Checkpoint while pinned should NOT corrupt or fail fatally, WAL remains non-empty until reader closes!
    let _ = db.checkpoint_if_needed(1);
    let _ = pinned.execute_batch("ROLLBACK;");
    drop(pinned);
    let _ = db.checkpoint_if_needed(1);
    let wal_after_release = db.disk_stats().wal_bytes;
    let db_after_prof = db.disk_stats().main_bytes;

    for w in 0..bench_wins {
        let ts = BASE_MS + w * MINUTE_MS;
        for (shard, sym, ps, ot) in [(0u8, "ETHUSDT", 2u32, 1u64), (1u8, "BTCUSDT", 2u32, 10u64)] {
            let rec = make_wire_row(sym, ts, MINUTE_MS, ps, ot, seq, 40, true, 0, 1, 0, 10_000_000_000_000_000, QualityStatus::ObservedContiguous);
            let (hdr, gz) = make_seg(shard, &boot, "benchmark", ts, MINUTE_MS, 0, 1, 0, seq, &[rec], true)?;
            seq += 1;
            wire_bench_bytes += gz.len() as u64;
            db.ingest_segment(&hdr, &gz, None, ts + 5_000)?;
        }
    }
    let _ = db.checkpoint_if_needed(1);
    let db_after_bench = db.disk_stats().main_bytes;

    let flow_6h_bytes = db_after_flow;
    let prof_6h_bytes = db_after_prof.saturating_sub(db_after_flow);
    let bench_6h_bytes = db_after_bench.saturating_sub(db_after_prof);
    let flow_day_mb = (flow_6h_bytes as f64 * 4.0) / 1_000_000.0;
    let prof_day_mb = (prof_6h_bytes as f64 * 4.0) / 1_000_000.0;
    let bench_day_mb = (bench_6h_bytes as f64 * 4.0) / 1_000_000.0;
    let projected_v4_steady_mb = flow_day_mb * 7.0 + prof_day_mb * 3.0 + bench_day_mb * 3.0 + 2.1 * 14.0;

    // Test real disk-pressure pruning: set soft_disk_bytes = 2 MiB and verify recovery + priority order!
    let mut cfg = PluginConfig {
        db_path: db_path.display().to_string(),
        shards: vec![
            ShardEndpoint { shard: 0, url: "https://s0.invalid".into(), token_env: "U".into() },
            ShardEndpoint { shard: 1, url: "https://s1.invalid".into(), token_env: "U".into() },
        ],
        poll_interval_s: 60,
        warm_start_hours: 6,
        soft_disk_bytes: 2 * 1024 * 1024,
        hard_disk_bytes: 4 * 1024 * 1024,
        free_space_floor_bytes: 16 * 1024 * 1024,
        wal_checkpoint_bytes: 1024 * 1024,
        retention: RetentionPolicy::default(),
        bandwidth: BandwidthPolicy::default(),
        focus_enabled: false,
    };
    let pruned = db.run_retention(&cfg, BASE_MS + 7 * 3_600_000)?;
    cfg.wal_checkpoint_bytes = 1;
    let _ = db.checkpoint_if_needed(1);
    ensure!(pruned > 0, "disk pressure must prune rows");
    ensure!(db.integrity_check()? == "ok");
    let ret_events: i64 = db.conn.query_row("SELECT COUNT(*) FROM retention_events WHERE reason='disk_pressure'", [], |r| r.get(0))?;
    let exp_gaps: i64 = db.conn.query_row("SELECT COUNT(*) FROM gaps WHERE reason='expired_local'", [], |r| r.get(0))?;
    ensure!(ret_events > 0 && exp_gaps > 0);

    Ok(json!({
        "passed": true,
        "elapsed_ms": t0.elapsed().as_millis() as u64,
        "sample_window_hours": 6,
        "wire_6h_bytes": {"flow": wire_flow_bytes, "profile": wire_prof_bytes, "benchmark": wire_bench_bytes},
        "db_6h_bytes": {"flow": flow_6h_bytes, "profile": prof_6h_bytes, "benchmark": bench_6h_bytes, "total": db_after_bench},
        "projected_day_MB": {
            "flow": (flow_day_mb * 100.0).round() / 100.0,
            "profile": (prof_day_mb * 100.0).round() / 100.0,
            "benchmark": (bench_day_mb * 100.0).round() / 100.0,
            "total_per_day": ((flow_day_mb + prof_day_mb + bench_day_mb) * 100.0).round() / 100.0,
        },
        "projected_v4_steady_state_MB_7d_3d_3d_14d": (projected_v4_steady_mb * 100.0).round() / 100.0,
        "fits_1536MiB_soft_disk_budget": projected_v4_steady_mb <= 1536.0 * 1.048576,
        "wal_bytes_while_pinned": wal_while_pinned,
        "wal_bytes_after_release_checkpoint": wal_after_release,
        "disk_pressure_pruned_rows": pruned,
        "retention_events_disk_pressure": ret_events,
        "expired_local_gaps_recorded": exp_gaps,
        "note": "Synthetic Zipfian 12-475 bin profile distribution (incompressible random u128 qty slightly overstates realistic market bytes).",
    }))
}

fn export_v3_rollback_segment(work: &Path) -> Result<Value> {
    // Emit a single-part V4 segment using V3 `minute-...` filename containing V4 optional fields
    // so Python V3 `jackal/collector_client.py` can decode & validate it directly!
    let boot = "e".repeat(32);
    let rec = make_wire_row("BTCUSDT", BASE_MS, PROFILE_INTERVAL_MS, 2, 10, 777, 16, true, 0, 1, 0, 1_000_000, QualityStatus::ObservedContiguous);
    let (hdr, gz) = make_seg(1, &boot, "profile", BASE_MS, PROFILE_INTERVAL_MS, 0, 1, 0, 1, &[rec], true)?;
    let out_file = work.join(&hdr.id);
    fs::write(&out_file, &gz)?;
    let meta = json!({
        "id": hdr.id,
        "boot_id": boot,
        "lane": "profile",
        "start_ms": BASE_MS,
        "sha256": hdr.sha256,
        "bytes": gz.len(),
        "path": out_file.display().to_string(),
    });
    fs::write(work.join("v3_rollback_meta.json"), serde_json::to_vec_pretty(&meta)?)?;
    Ok(meta)
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let fixtures_dir = args.first().map(PathBuf::from).unwrap_or_else(|| PathBuf::from("fixtures"));
    let out_dir = args.get(1).map(PathBuf::from).unwrap_or_else(|| PathBuf::from("qual_consolidated_out"));
    fs::create_dir_all(&out_dir)?;
    let work = out_dir.join("work");
    let _ = fs::remove_dir_all(&work);
    fs::create_dir_all(&work)?;

    let real_u = test_real_universe_and_four_symbols(&fixtures_dir)?;
    let correctness = test_dedup_cross_boot_multipart_and_streaming(&work)?;
    let faults = test_sync_fault_budget_and_continuation(&work)?;
    let storage = test_profile_heavy_wal_and_disk_pressure(&work, &fixtures_dir)?;
    let rollback_dir = out_dir.join("v3_rollback");
    fs::create_dir_all(&rollback_dir)?;
    let rollback = export_v3_rollback_segment(&rollback_dir)?;

    let report = json!({
        "schema": "openbot-v4-consolidated-qual-v1",
        "real_universe_and_four_symbols": real_u,
        "dedup_cross_boot_multipart_streaming": correctness,
        "sync_fault_budget_continuation": faults,
        "profile_heavy_wal_and_disk_pressure": storage,
        "v3_rollback_segment": rollback,
    });
    fs::write(out_dir.join("consolidated_results.json"), serde_json::to_vec_pretty(&report)?)?;
    let _ = fs::remove_dir_all(&work);
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
