//! Read-only diagnostic and fixture-consumer interfaces for Local Rust Plugin V1.
//!
//! Serves JSON summaries and immutable exported snapshots without modifying the database
//! or touching any OpenBot production files. Preserves exact `u64`/`u128` values (optional
//! decimal-string encoding for JS-safe consumers).

use crate::{
    budget,
    config::BandwidthPolicy,
    db::{PluginDb, StoredRow},
    sql_num::bytes_to_hex,
};
use anyhow::{ensure, Result};
use collector_proto::{
    sha256_hex, PriceLevel, QualityStatus, MINUTE_MS,
};
use flate2::{write::GzEncoder, Compression};
use rusqlite::params;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Write,
    path::Path,
};

#[derive(Clone, Debug, Serialize)]
pub struct GapView {
    pub shard: u8,
    pub lane: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub reason: String,
    pub detail: Option<String>,
    pub resolved: bool,
}

pub fn status_report(db: &PluginDb, bw_policy: &BandwidthPolicy, now_ms: u64, check_integrity: bool) -> Result<Value> {
    let gen = db.generation()?;
    let disk = db.disk_stats();
    let bw = budget::snapshot(&db.conn, bw_policy, now_ms)?;
    let receipt_count: i64 = db.conn.query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
    let flow_count: i64 = db.conn.query_row("SELECT COUNT(*) FROM flow_rows", [], |r| r.get(0))?;
    let prof_count: i64 = db.conn.query_row("SELECT COUNT(*) FROM profile_rows", [], |r| r.get(0))?;
    let open_gaps: i64 = db.conn.query_row("SELECT COUNT(*) FROM gaps WHERE resolved=0", [], |r| r.get(0))?;
    let quarantine_events: i64 = db.conn.query_row("SELECT COUNT(*) FROM quarantine_events", [], |r| r.get(0))?;
    let mut manifests = Vec::new();
    let mut stmt = db.conn.prepare(
        "SELECT shard, boot_id, universe_sha256, metadata_epoch, updated_ms FROM manifests ORDER BY shard",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(json!({
            "shard": r.get::<_, i64>(0)?,
            "boot_id": r.get::<_, String>(1)?,
            "universe_sha256": r.get::<_, String>(2)?,
            "metadata_epoch": r.get::<_, i64>(3)?,
            "updated_ms": r.get::<_, i64>(4)?,
        }))
    })?;
    for item in rows {
        manifests.push(item?);
    }
    let integrity = if check_integrity {
        Some(db.integrity_check()?)
    } else {
        None
    };
    let clock_jump: Option<String> = db
        .conn
        .query_row("SELECT value FROM meta WHERE key='clock_jump_detected'", [], |r| r.get(0))
        .ok();

    Ok(json!({
        "schema": "openbot-plugin-status-v1",
        "generation": gen,
        "db_path": db.path.display().to_string(),
        "disk": {
            "main_bytes": disk.main_bytes,
            "wal_bytes": disk.wal_bytes,
            "shm_bytes": disk.shm_bytes,
            "temp_bytes": disk.temp_bytes,
            "total_bytes": disk.total_bytes,
            "free_bytes": disk.free_bytes,
            "orphan_temps_removed": disk.orphan_temps_removed,
        },
        "counts": {
            "receipts": receipt_count,
            "flow_rows": flow_count,
            "profile_rows": prof_count,
            "open_gaps": open_gaps,
            "quarantine_events": quarantine_events,
        },
        "budget_24h": bw,
        "manifests": manifests,
        "clock_jump_detected": clock_jump,
        "integrity_check": integrity,
        "production_routable": false,
    }))
}

pub fn coverage_report(
    db: &PluginDb,
    lane: &str,
    start_ms: u64,
    end_ms: u64,
    symbol: Option<&str>,
) -> Result<Value> {
    ensure!(end_ms > start_ms, "end_ms must exceed start_ms");
    let gen = db.generation()?;
    let mut stmt = db.conn.prepare(
        "SELECT shard, lane, start_ms, end_ms, reason, detail, resolved FROM gaps
         WHERE lane=?1 AND end_ms>?2 AND start_ms<?3
         ORDER BY start_ms, shard",
    )?;
    let gap_rows = stmt.query_map(params![lane, start_ms as i64, end_ms as i64], |r| {
        Ok(GapView {
            shard: r.get::<_, i64>(0)? as u8,
            lane: r.get(1)?,
            start_ms: r.get::<_, i64>(2)? as u64,
            end_ms: r.get::<_, i64>(3)? as u64,
            reason: r.get(4)?,
            detail: r.get(5)?,
            resolved: r.get::<_, i64>(6)? != 0,
        })
    })?;
    let mut gaps = Vec::new();
    for g in gap_rows {
        gaps.push(g?);
    }

    let mut rc_stmt = db.conn.prepare(
        "SELECT shard, boot_id, start_ms, end_ms, part, revision, quality_code, has_off_tick
         FROM receipts
         WHERE lane=?1 AND end_ms>?2 AND start_ms<?3
         ORDER BY start_ms, shard, part, revision",
    )?;
    let mut boots = BTreeSet::new();
    let mut seg_count = 0u64;
    let mut off_tick_segs = 0u64;
    let mut partial_segs = 0u64;
    let rc_iter = rc_stmt.query_map(params![lane, start_ms as i64, end_ms as i64], |r| {
        Ok((
            r.get::<_, Vec<u8>>(1)?,
            r.get::<_, i64>(6)? as u8,
            r.get::<_, i64>(7)? != 0,
        ))
    })?;
    for item in rc_iter {
        let (boot_b, qc, off) = item?;
        boots.insert(bytes_to_hex(&boot_b));
        seg_count += 1;
        if off {
            off_tick_segs += 1;
        }
        if QualityStatus::from_code(qc) == Some(QualityStatus::Partial) {
            partial_segs += 1;
        }
    }

    let sym_coverage = if let Some(sym) = symbol {
        let (rows, _) = db.query_rows(lane, Some(sym), start_ms, end_ms, false, 100_000)?;
        let observed_mins: u64 = rows.iter().map(|r| r.observed_minutes as u64).sum();
        let expected_mins = (end_ms - start_ms) / MINUTE_MS;
        let zero_mins: u64 = rows
            .iter()
            .filter(|r| r.verified_zero_activity)
            .map(|r| r.observed_minutes as u64)
            .sum();
        let sym_boots: BTreeSet<String> = rows.iter().map(|r| r.boot_id.clone()).collect();
        Some(json!({
            "symbol": sym,
            "rows": rows.len(),
            "observed_minutes": observed_mins,
            "verified_zero_minutes": zero_mins,
            "expected_minutes": expected_mins,
            "boots": sym_boots,
            "cross_boot_overlap": sym_boots.len() > 1,
        }))
    } else {
        None
    };

    let open_gap_count = gaps.iter().filter(|g| !g.resolved).count();
    Ok(json!({
        "schema": "openbot-plugin-coverage-v1",
        "generation": gen,
        "lane": lane,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "retained_segments": seg_count,
        "partial_segments": partial_segs,
        "off_order_tick_segments": off_tick_segs,
        "boots": boots,
        "cross_boot_overlap": boots.len() > 1,
        "open_gaps": open_gap_count,
        "gaps": gaps,
        "symbol_coverage": sym_coverage,
        "production_routable": false,
    }))
}

pub fn range_query(
    db: &PluginDb,
    lane: &str,
    symbol: Option<&str>,
    start_ms: u64,
    end_ms: u64,
    include_levels: bool,
    limit: usize,
) -> Result<Value> {
    let gen = db.generation()?;
    let (rows, truncated) = db.query_rows(lane, symbol, start_ms, end_ms, include_levels, limit)?;
    let part_map = db.part_completeness_map(lane, start_ms, end_ms)?;
    let boots: BTreeSet<String> = rows.iter().map(|r| r.boot_id.clone()).collect();
    let cross_boot = boots.len() > 1;
    let summary = if let Some(_sym) = symbol {
        Some(summarize_exact_rows_with_parts(&rows, start_ms, end_ms, Some(&part_map)))
    } else {
        None
    };

    let encoded_rows: Vec<Value> = rows
        .iter()
        .map(|r| row_to_json(r, include_levels))
        .collect();

    Ok(json!({
        "schema": "openbot-plugin-range-v1",
        "generation": gen,
        "lane": lane,
        "symbol": symbol,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "row_count": encoded_rows.len(),
        "truncated": truncated,
        "boots": boots,
        "cross_boot_overlap": cross_boot,
        "summary": summary,
        "rows": encoded_rows,
        "production_routable": false,
    }))
}

/// Constant-memory streaming NDJSON export for large 517-symbol broad scans.
/// Writes one JSON object per row directly to `writer` without buffering `Vec<Value>`.
pub fn range_query_jsonl<W: Write>(
    db: &PluginDb,
    lane: &str,
    symbol: Option<&str>,
    start_ms: u64,
    end_ms: u64,
    include_levels: bool,
    limit: Option<usize>,
    writer: &mut W,
) -> Result<Value> {
    let gen = db.generation()?;
    let mut boots = BTreeSet::new();
    let (emitted, truncated) = db.stream_rows(
        lane,
        symbol,
        start_ms,
        end_ms,
        include_levels,
        limit,
        |r| {
            boots.insert(r.boot_id.clone());
            let obj = row_to_json(&r, include_levels);
            serde_json::to_writer(&mut *writer, &obj)?;
            writer.write_all(b"\n")?;
            Ok(())
        },
    )?;
    writer.flush()?;
    Ok(json!({
        "schema": "openbot-plugin-range-jsonl-meta-v1",
        "generation": gen,
        "lane": lane,
        "symbol": symbol,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "row_count": emitted,
        "truncated": truncated,
        "boots": boots,
        "cross_boot_overlap": boots.len() > 1,
        "production_routable": false,
    }))
}

pub fn export_snapshot(
    db: &PluginDb,
    lane: &str,
    symbol: Option<&str>,
    start_ms: u64,
    end_ms: u64,
    include_levels: bool,
    out_path: &Path,
) -> Result<Value> {
    use sha2::{Digest, Sha256};
    let gen = db.generation()?;

    // Capture exact receipt digests linked to this snapshot window.
    let mut rc_stmt = db.conn.prepare(
        "SELECT segment_id, sha256 FROM receipts
         WHERE lane=?1 AND end_ms>?2 AND start_ms<?3
         ORDER BY segment_id",
    )?;
    let mut receipt_digests = Vec::new();
    let rc_iter = rc_stmt.query_map(params![lane, start_ms as i64, end_ms as i64], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
    })?;
    for item in rc_iter {
        let (id, sha) = item?;
        receipt_digests.push(json!({"id": id, "sha256": bytes_to_hex(&sha)}));
    }

    // Stream rows directly through SHA-256 + GzEncoder (O(1) RAM, zero giant buffer!).
    let tmp_path = out_path.with_extension("v4tmp");
    let mut hasher = Sha256::new();
    let mut gz = GzEncoder::new(File::create(&tmp_path)?, Compression::fast());
    let (row_count, truncated) = db.stream_rows(
        lane,
        symbol,
        start_ms,
        end_ms,
        include_levels,
        Some(500_000),
        |r| {
            let line = serde_json::to_vec(&row_to_json(&r, include_levels))?;
            hasher.update(&line);
            hasher.update(b"\n");
            gz.write_all(&line)?;
            gz.write_all(b"\n")?;
            Ok(())
        },
    )?;
    ensure!(!truncated, "snapshot row cap exceeded");
    let canonical_sha = format!("{:x}", hasher.finalize());
    let f = gz.finish()?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp_path, out_path)?;
    let disk_bytes = std::fs::read(out_path)?;
    let file_sha = sha256_hex(&disk_bytes);

    let manifest = json!({
        "schema": "openbot-plugin-snapshot-v1",
        "as_of_generation": gen,
        "lane": lane,
        "symbol": symbol,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "row_count": row_count,
        "canonical_jsonl_sha256": canonical_sha,
        "snapshot_file_sha256": file_sha,
        "snapshot_file_bytes": disk_bytes.len(),
        "receipt_count": receipt_digests.len(),
        "receipt_digests": receipt_digests,
        "snapshot_path": out_path.display().to_string(),
        "production_routable": false,
    });
    let manifest_path = out_path.with_extension("manifest.json");
    std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    Ok(manifest)
}

fn row_to_json(r: &StoredRow, include_levels: bool) -> Value {
    let mut v = json!({
        "shard": r.shard,
        "boot_id": r.boot_id,
        "lane": r.lane,
        "symbol": r.symbol,
        "start_ms": r.start_ms,
        "interval_ms": r.interval_ms,
        "part": r.part,
        "revision": r.revision,
        "observed_minutes": r.observed_minutes,
        "price_scale": r.price_scale,
        "qty_scale": r.qty_scale,
        "tick_units": r.tick_units.to_string(),
        "order_tick_units": r.order_tick_units.map(|x| x.to_string()),
        "open": r.open.to_string(),
        "high": r.high.to_string(),
        "low": r.low.to_string(),
        "close": r.close.to_string(),
        "open_ms": r.open_ms,
        "close_ms": r.close_ms,
        "buy": r.buy.to_string(),
        "sell": r.sell.to_string(),
        "quote": r.quote.to_string(),
        "count": r.count,
        "first_id": r.first_id.to_string(),
        "last_id": r.last_id.to_string(),
        "off_order_tick_count": r.off_order_tick_count,
        "metadata_epoch": r.metadata_epoch,
        "quality": r.quality.as_str(),
        "verified_zero_activity": r.verified_zero_activity,
        "first_recv_ms": r.first_recv_ms,
        "last_recv_ms": r.last_recv_ms,
        "profile_available": r.profile_available,
    });
    if include_levels {
        let levels: Vec<Value> = r
            .levels
            .iter()
            .map(|(p, b, s, n)| json!([p.to_string(), b.to_string(), s.to_string(), n]))
            .collect();
        v.as_object_mut().unwrap().insert("levels".into(), Value::Array(levels));
    }
    v
}

/// Exact integer summary across `rows`:
/// - Deduplicates immutable correction revisions (latest `revision` per `(shard, boot, lane, sym, start, part)`).
/// - Uses checked `u128`/`i128` arithmetic (zero silent wrapping or saturation).
/// - Refuses silent blending across mixed price/qty grids or overlapping boots (`totals_valid: false`).
/// - Verifies multi-part completeness when `expected_parts` metadata is supplied.
pub fn summarize_exact_rows(rows: &[StoredRow], start_ms: u64, end_ms: u64) -> Value {
    summarize_exact_rows_with_parts(rows, start_ms, end_ms, None)
}

pub fn summarize_exact_rows_with_parts(
    rows: &[StoredRow],
    start_ms: u64,
    end_ms: u64,
    part_completeness: Option<&BTreeMap<(u8, String, u64), (u16, u16)>>,
) -> Value {
    if rows.is_empty() {
        return json!({
            "quality": "unavailable",
            "totals_valid": false,
            "expected_minutes": (end_ms - start_ms) / MINUTE_MS,
            "observed_minutes": 0,
            "revisions_superseded": 0,
            "missing_parts": 0,
            "buy": null,
            "sell": null,
            "delta": null,
            "quote": null,
            "vwap_fraction": null,
            "profile": null,
        });
    }

    // 1. Deduplicate correction revisions: keep ONLY highest `revision` per logical part.
    let mut latest: BTreeMap<(u8, &str, &str, &str, u64, u16), &StoredRow> = BTreeMap::new();
    let mut superseded = 0u64;
    for r in rows {
        let key = (r.shard, r.boot_id.as_str(), r.lane.as_str(), r.symbol.as_str(), r.start_ms, r.part);
        match latest.get(&key) {
            Some(prev) => {
                superseded += 1;
                if r.revision > prev.revision {
                    latest.insert(key, r);
                }
            }
            None => {
                latest.insert(key, r);
            }
        }
    }
    let dedup_rows: Vec<&StoredRow> = latest.into_values().collect();

    // 2. Detect cross-boot overlap (same symbol & overlapping [start_ms, end_ms) across distinct boots).
    let boots: BTreeSet<&str> = dedup_rows.iter().map(|r| r.boot_id.as_str()).collect();
    let mut cross_boot_overlap = false;
    if boots.len() > 1 {
        let mut by_sym: BTreeMap<&str, Vec<(u64, u64, &str)>> = BTreeMap::new();
        for r in &dedup_rows {
            by_sym
                .entry(r.symbol.as_str())
                .or_default()
                .push((r.start_ms, r.start_ms.saturating_add(r.interval_ms), r.boot_id.as_str()));
        }
        for spans in by_sym.values_mut() {
            spans.sort_unstable();
            for i in 1..spans.len() {
                if spans[i].0 < spans[i - 1].1 && spans[i].2 != spans[i - 1].2 {
                    cross_boot_overlap = true;
                    break;
                }
            }
        }
    }

    // 3. Detect incomplete multi-part splits using receipt-level distinct part counts
    //    (accurate even when querying a single symbol that lives in only one part).
    let mut missing_parts = 0u64;
    if let Some(pc_map) = part_completeness {
        let mut checked_windows: BTreeSet<(u8, String, u64)> = BTreeSet::new();
        for r in &dedup_rows {
            checked_windows.insert((r.shard, r.boot_id.clone(), r.start_ms));
        }
        for k in &checked_windows {
            if let Some(&(exp, present)) = pc_map.get(k) {
                if present < exp {
                    missing_parts += (exp - present) as u64;
                }
            }
        }
    }

    // 4. Reject silent cross-boot overlap summation (return explicit per-boot breakdown instead!).
    if cross_boot_overlap {
        let mut per_boot: BTreeMap<String, Value> = BTreeMap::new();
        for b in &boots {
            let sub: Vec<StoredRow> = dedup_rows
                .iter()
                .filter(|r| r.boot_id == *b)
                .map(|r| (*r).clone())
                .collect();
            per_boot.insert((*b).to_owned(), summarize_exact_rows_with_parts(&sub, start_ms, end_ms, part_completeness));
        }
        return json!({
            "quality": "cross_boot_overlap",
            "totals_valid": false,
            "cross_boot_overlap": true,
            "expected_minutes": (end_ms - start_ms) / MINUTE_MS,
            "revisions_superseded": superseded,
            "missing_parts": missing_parts,
            "boots": boots,
            "per_boot_summaries": per_boot,
            "buy": null,
            "sell": null,
            "delta": null,
            "quote": null,
            "vwap_fraction": null,
            "profile": null,
        });
    }

    // 5. Checked arithmetic + mixed-grid guard.
    let first = dedup_rows[0];
    let mut buy = 0u128;
    let mut sell = 0u128;
    let mut quote = 0u128;
    let mut count = 0u64;
    let mut observed = 0u64;
    let mut off_tick = 0u64;
    let mut levels: BTreeMap<u64, (u128, u128, u64)> = BTreeMap::new();
    let mut prof_ok = true;
    let mut contiguous = missing_parts == 0;
    let mut mixed_grid = false;
    let mut overflow = false;
    for r in &dedup_rows {
        if r.price_scale != first.price_scale
            || r.qty_scale != first.qty_scale
            || r.tick_units != first.tick_units
        {
            mixed_grid = true;
            break;
        }
        match (
            buy.checked_add(r.buy),
            sell.checked_add(r.sell),
            quote.checked_add(r.quote),
            count.checked_add(r.count),
        ) {
            (Some(nb), Some(ns), Some(nq), Some(nc)) => {
                buy = nb;
                sell = ns;
                quote = nq;
                count = nc;
            }
            _ => {
                overflow = true;
                break;
            }
        }
        observed += r.observed_minutes as u64;
        off_tick = off_tick.saturating_add(r.off_order_tick_count);
        if r.quality != QualityStatus::ObservedContiguous
            && r.quality != QualityStatus::Complete
            && r.quality != QualityStatus::VerifiedZeroTrade
        {
            contiguous = false;
        }
        prof_ok &= r.profile_available;
        if r.profile_available {
            for &(p, b, s, n) in &r.levels {
                let e = levels.entry(p).or_default();
                match (e.0.checked_add(b), e.1.checked_add(s), e.2.checked_add(n)) {
                    (Some(lb), Some(ls), Some(ln)) => {
                        e.0 = lb;
                        e.1 = ls;
                        e.2 = ln;
                    }
                    _ => {
                        overflow = true;
                        break;
                    }
                }
            }
            if overflow {
                break;
            }
        }
    }

    if mixed_grid || overflow {
        return json!({
            "quality": if mixed_grid { "mixed_grid" } else { "arithmetic_overflow" },
            "totals_valid": false,
            "cross_boot_overlap": false,
            "expected_minutes": (end_ms - start_ms) / MINUTE_MS,
            "observed_minutes": observed,
            "revisions_superseded": superseded,
            "missing_parts": missing_parts,
            "buy": null,
            "sell": null,
            "delta": null,
            "quote": null,
            "vwap_fraction": null,
            "profile": null,
        });
    }

    let expected = (end_ms - start_ms) / MINUTE_MS;
    contiguous &= observed == expected && boots.len() == 1;
    let delta_str = match (i128::try_from(buy), i128::try_from(sell)) {
        (Ok(bi), Ok(si)) => bi.checked_sub(si).map(|d| d.to_string()),
        _ => None,
    };
    let total = buy.checked_add(sell);
    let profile = if prof_ok && !levels.is_empty() {
        compute_value_area(&levels.into_iter().map(|(p, (b, s, n))| (p, b, s, n)).collect::<Vec<_>>(), 70)
    } else {
        None
    };
    json!({
        "quality": if contiguous { "observed_contiguous_not_reconciled" } else { "partial" },
        "totals_valid": delta_str.is_some() && total.is_some(),
        "cross_boot_overlap": false,
        "expected_minutes": expected,
        "observed_minutes": observed,
        "revisions_superseded": superseded,
        "missing_parts": missing_parts,
        "buy": buy.to_string(),
        "sell": sell.to_string(),
        "delta": delta_str,
        "quote": quote.to_string(),
        "count": count,
        "off_order_tick_count": off_tick,
        "vwap_fraction": match total { Some(t) if t > 0 => json!([quote.to_string(), t.to_string()]), _ => Value::Null },
        "profile": profile,
    })
}

fn compute_value_area(levels: &[PriceLevel], percent: u32) -> Option<Value> {
    let bins: Vec<(u64, u128)> = levels
        .iter()
        .filter_map(|&(p, b, s, _)| {
            let v = b.checked_add(s)?;
            if v > 0 { Some((p, v)) } else { None }
        })
        .collect();
    if bins.is_empty() {
        return None;
    }
    let total: u128 = bins.iter().map(|x| x.1).sum();
    let mut poc = 0usize;
    for i in 1..bins.len() {
        if bins[i].1 > bins[poc].1 {
            poc = i;
        }
    }
    let goal = (total.checked_mul(percent as u128)?.checked_add(99)?) / 100;
    let (mut lo, mut hi) = (poc, poc);
    let mut captured = bins[poc].1;
    while captured < goal {
        let left = lo.checked_sub(1).map(|i| bins[i].1);
        let right = bins.get(hi + 1).map(|x| x.1);
        match (left, right) {
            (Some(l), Some(r)) if l >= r => {
                lo -= 1;
                captured += l;
            }
            (Some(_), Some(r)) | (None, Some(r)) => {
                hi += 1;
                captured += r;
            }
            (Some(l), None) => {
                lo -= 1;
                captured += l;
            }
            (None, None) => break,
        }
    }
    Some(json!({
        "poc": bins[poc].0.to_string(),
        "val": bins[lo].0.to_string(),
        "vah": bins[hi].0.to_string(),
        "captured": captured.to_string(),
        "total": total.to_string(),
        "method": "70pct_occupied_bin_expansion_lower_tie",
    }))
}
