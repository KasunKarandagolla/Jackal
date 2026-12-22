//! Standalone SQLite WAL storage engine for Local Rust Plugin V1 (`collector_v4.sqlite3`).
//!
//! Guarantees:
//! - Single-writer OS lock (`.writer.lock` via `fs2`, auto-released on crash/SIGKILL).
//! - WAL mode + FULL synchronous durability + bounded `busy_timeout`.
//! - Typed scalar `flow_rows` (no per-row JSON/zlib bloat!) and lossless compact binary `profile_rows`.
//! - Exact lossless `u64`/`u128` encoding (never floating point).
//! - Full V4 segment PK `(shard, boot_id, lane, start_ms, part, revision)`.
//! - Atomic per-segment commit of rows + receipt + coverage + gap resolution.
//! - Prune-BEFORE-write ceiling recovery (eliminates V3 `open_db()` deadlock!).
//! - Clock-jump protection before age-based pruning.
//! - Dirty-day incremental `daily` rollups with exact lineage SHA-256 (fixes V3 BTC/ETH rebuild bug).

use crate::{
    config::{PluginConfig, RetentionPolicy, DAY_MS},
    sql_num::{bytes_to_hex, decode_opt_u64, decode_u128, decode_u64, encode_opt_u64, encode_u128, encode_u64, hex_to_bytes},
};
use anyhow::{bail, ensure, Context, Result};
use collector_proto::{
    codec::{decode_and_validate_segment, decode_levels_compact, encode_levels_compact},
    is_valid_boot_id, PriceLevel, QualityStatus, V4ManifestFrame, V4SegmentHeader, WireRecord,
    MINUTE_MS,
};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
};

pub const SCHEMA_VERSION: &str = "4";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestOutcome {
    Accepted { rows: usize },
    Duplicate,
}

#[derive(Clone, Debug)]
pub struct DiskStats {
    pub main_bytes: u64,
    pub wal_bytes: u64,
    pub shm_bytes: u64,
    pub temp_bytes: u64,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub orphan_temps_removed: u64,
}

#[derive(Clone, Debug)]
pub struct StoredRow {
    pub shard: u8,
    pub boot_id: String,
    pub lane: String,
    pub symbol: String,
    pub start_ms: u64,
    pub interval_ms: u64,
    pub part: u16,
    pub revision: u16,
    pub observed_minutes: u32,
    pub price_scale: u32,
    pub qty_scale: u32,
    pub tick_units: u64,
    pub order_tick_units: Option<u64>,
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
    pub off_order_tick_count: u64,
    pub metadata_epoch: u32,
    pub quality: QualityStatus,
    pub verified_zero_activity: bool,
    pub first_recv_ms: Option<u64>,
    pub last_recv_ms: Option<u64>,
    pub profile_available: bool,
    pub levels: Vec<PriceLevel>,
}

pub struct PluginDb {
    pub conn: Connection,
    pub path: PathBuf,
    _writer_lock: Option<File>,
    pub orphan_temps_removed: u64,
}

fn temp_suffix(name: &str) -> bool {
    name.ends_with(".v4tmp")
}

impl PluginDb {
    /// Open the database in exclusive single-writer mode (creates schema, recovers orphan temps).
    pub fn open_writer(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let lock_path = path.with_extension("writer.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open writer lock {}", lock_path.display()))?;
        lock.try_lock_exclusive()
            .context("another collector-plugin writer already owns this database")?;

        let orphan_temps_removed = cleanup_orphan_temps(path);

        let conn = Connection::open(path)
            .with_context(|| format!("open sqlite {}", path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "busy_timeout", 5_000)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // Only takes effect on new databases; safe no-op on existing.
        let _ = conn.pragma_update(None, "auto_vacuum", "INCREMENTAL");
        init_schema(&conn)?;
        Ok(Self {
            conn,
            path: path.to_path_buf(),
            _writer_lock: Some(lock),
            orphan_temps_removed,
        })
    }

    /// Open the database strictly read-only for concurrent consumer queries and snapshots.
    pub fn open_readonly(path: &Path) -> Result<Self> {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)
            .with_context(|| format!("open readonly sqlite {}", path.display()))?;
        conn.pragma_update(None, "query_only", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5_000)?;
        Ok(Self {
            conn,
            path: path.to_path_buf(),
            _writer_lock: None,
            orphan_temps_removed: 0,
        })
    }

    pub fn generation(&self) -> Result<u64> {
        let v: Option<String> = self
            .conn
            .query_row("SELECT value FROM meta WHERE key='generation'", [], |r| r.get(0))
            .optional()?;
        Ok(v.and_then(|s| s.parse().ok()).unwrap_or(0))
    }

    pub fn integrity_check(&self) -> Result<String> {
        let res: String = self
            .conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        Ok(res)
    }

    pub fn disk_stats(&self) -> DiskStats {
        let file_len = |p: PathBuf| fs::metadata(p).map(|m| m.len()).unwrap_or(0);
        let main_bytes = file_len(self.path.clone());
        let wal_bytes = file_len(append_suffix(&self.path, "-wal"));
        let shm_bytes = file_len(append_suffix(&self.path, "-shm"));
        let mut temp_bytes = 0u64;
        if let Some(parent) = self.path.parent() {
            if let Ok(iter) = fs::read_dir(parent) {
                for e in iter.flatten() {
                    if let Some(n) = e.file_name().to_str() {
                        if temp_suffix(n) {
                            temp_bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
                        }
                    }
                }
            }
        }
        let free_dir = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let free_bytes = fs2::available_space(free_dir).unwrap_or(0);
        DiskStats {
            main_bytes,
            wal_bytes,
            shm_bytes,
            temp_bytes,
            total_bytes: main_bytes + wal_bytes + shm_bytes + temp_bytes,
            free_bytes,
            orphan_temps_removed: self.orphan_temps_removed,
        }
    }

    /// Checkpoint WAL safely without killing active readers; runs incremental vacuum if idle.
    pub fn checkpoint_if_needed(&self, wal_limit_bytes: u64) -> Result<bool> {
        let wal_bytes = fs::metadata(append_suffix(&self.path, "-wal"))
            .map(|m| m.len())
            .unwrap_or(0);
        if wal_bytes < wal_limit_bytes {
            return Ok(false);
        }
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        let _ = self.conn.execute_batch("PRAGMA incremental_vacuum(256);");
        Ok(true)
    }

    pub fn store_manifest(&self, manifest: &V4ManifestFrame, body_json: &str, now_ms: u64) -> Result<()> {
        ensure!(manifest.shard <= 1, "invalid shard");
        ensure!(is_valid_boot_id(&manifest.boot_id), "invalid boot_id");
        self.conn.execute(
            "INSERT OR REPLACE INTO manifests(shard, boot_id, universe_sha256, metadata_epoch, updated_ms, body_json)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                manifest.shard as i64,
                manifest.boot_id,
                manifest.universe_sha256,
                manifest.metadata_epoch as i64,
                now_ms as i64,
                body_json
            ],
        )?;
        Ok(())
    }

    pub fn record_gap(
        &self,
        shard: u8,
        lane: &str,
        start_ms: u64,
        end_ms: u64,
        reason: &str,
        detail: Option<&str>,
        now_ms: u64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO gaps(shard, lane, start_ms, end_ms, reason, detail, recorded_ms, resolved)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
            params![
                shard as i64,
                lane,
                start_ms as i64,
                end_ms as i64,
                reason,
                detail,
                now_ms as i64
            ],
        )?;
        Ok(())
    }

    pub fn held_segment_ids(&self, shard: u8, lane: &str, start_ms: u64, end_ms: u64) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT segment_id FROM receipts
             WHERE shard=?1 AND lane=?2 AND start_ms>=?3 AND start_ms<?4
             ORDER BY start_ms DESC LIMIT 256",
        )?;
        let rows = stmt.query_map(
            params![shard as i64, lane, start_ms as i64, end_ms as i64],
            |r| r.get::<_, String>(0),
        )?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn missing_windows(
        &self,
        shard: u8,
        lane: &str,
        start_ms: u64,
        end_ms: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT start_ms, end_ms FROM receipts
             WHERE shard=?1 AND lane=?2 AND end_ms>?3 AND start_ms<?4
             ORDER BY start_ms, end_ms",
        )?;
        let rows = stmt.query_map(
            params![shard as i64, lane, start_ms as i64, end_ms as i64],
            |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
        )?;
        let mut covered = Vec::new();
        for item in rows {
            covered.push(item?);
        }
        let mut missing = Vec::new();
        let mut cur = start_ms;
        for (s, e) in covered {
            if s > cur {
                missing.push((cur, s.min(end_ms)));
            }
            cur = cur.max(e);
            if cur >= end_ms {
                break;
            }
        }
        if cur < end_ms {
            missing.push((cur, end_ms));
        }
        Ok(missing)
    }

    /// Atomically validate and commit one complete segment (rows + receipt + coverage + gap update).
    /// Checksum, bounds, conservation, duplicate and conflict checks run before commit.
    pub fn ingest_segment(
        &mut self,
        header: &V4SegmentHeader,
        gzip_bytes: &[u8],
        allowed_symbols: Option<&HashSet<String>>,
        now_ms: u64,
    ) -> Result<IngestOutcome> {
        header.validate(gzip_bytes.len() as u64)?;
        let actual_sha = collector_proto::sha256_hex(gzip_bytes);
        ensure!(
            actual_sha == header.sha256,
            "segment sha256 mismatch: expected {} got {}",
            header.sha256,
            actual_sha
        );
        let boot_bytes = hex_to_bytes(&header.boot_id, 16)?;
        let sha_bytes = hex_to_bytes(&header.sha256, 32)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // Check existing receipt by V4 full PK (shard, boot_id, lane, start_ms, part, revision).
        let existing: Option<(Vec<u8>, String)> = tx
            .query_row(
                "SELECT sha256, segment_id FROM receipts
                 WHERE shard=?1 AND boot_id=?2 AND lane=?3 AND start_ms=?4 AND part=?5 AND revision=?6",
                params![
                    header.shard as i64,
                    &boot_bytes,
                    &header.lane,
                    header.start_ms as i64,
                    header.part as i64,
                    header.revision as i64
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        if let Some((old_sha, old_id)) = existing {
            if old_sha == sha_bytes {
                tx.commit()?;
                return Ok(IngestOutcome::Duplicate);
            }
            let detail = format!(
                "receipt conflict for shard={} lane={} start={} part={} rev={}: existing={old_id} new={}",
                header.shard, header.lane, header.start_ms, header.part, header.revision, header.id
            );
            tx.execute(
                "INSERT INTO quarantine_events(ts_ms, shard, lane, segment_id, reason, detail)
                 VALUES(?1, ?2, ?3, ?4, 'digest_conflict', ?5)",
                params![now_ms as i64, header.shard as i64, &header.lane, &header.id, &detail],
            )?;
            tx.commit()?;
            bail!("{detail}");
        }

        // Detect cross-boot overlap explicitly (keep both boots separate, record boot_seam!).
        let other_boot: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM receipts
                 WHERE shard=?1 AND lane=?2 AND start_ms=?3 AND boot_id<>?4 LIMIT 1",
                params![
                    header.shard as i64,
                    &header.lane,
                    header.start_ms as i64,
                    &boot_bytes
                ],
                |r| r.get(0),
            )
            .optional()?;
        if other_boot.is_some() {
            tx.execute(
                "INSERT OR IGNORE INTO gaps(shard, lane, start_ms, end_ms, reason, detail, recorded_ms, resolved)
                 VALUES(?1, ?2, ?3, ?4, 'boot_seam', 'cross_boot_overlap_preserved_separately', ?5, 0)",
                params![
                    header.shard as i64,
                    &header.lane,
                    header.start_ms as i64,
                    header.end_ms as i64,
                    now_ms as i64
                ],
            )?;
        }

        // Bounded streaming decode + exact 4-tuple conservation check.
        let records = match decode_and_validate_segment(
            gzip_bytes,
            &header.lane,
            header.start_ms,
            allowed_symbols,
        ) {
            Ok(recs) => recs,
            Err(e) => {
                let msg = format!("{e:#}");
                tx.execute(
                    "INSERT INTO quarantine_events(ts_ms, shard, lane, segment_id, reason, detail)
                     VALUES(?1, ?2, ?3, ?4, 'decode_validation_failed', ?5)",
                    params![now_ms as i64, header.shard as i64, &header.lane, &header.id, &msg],
                )?;
                tx.commit()?;
                return Err(e);
            }
        };
        if header.row_count > 0 {
            ensure!(
                records.len() == header.row_count as usize,
                "row_count mismatch: header={} decoded={}",
                header.row_count,
                records.len()
            );
        }

        if header.lane == "flow" {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO flow_rows(
                    shard, boot_id, symbol, start_ms, part, revision,
                    interval_ms, observed_minutes, price_scale, qty_scale,
                    tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                    open_ms, close_ms, buy_u, sell_u, quote_u, agg_count,
                    first_id, last_id, off_tick_count, metadata_epoch, quality_code,
                    verified_zero, first_recv_ms, last_recv_ms
                ) VALUES(
                    ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,
                    ?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30
                )",
            )?;
            for rec in &records {
                let r = &rec.row;
                let q = QualityStatus::from_row_str(&r.quality)?;
                stmt.execute(params![
                    header.shard as i64,
                    &boot_bytes,
                    &r.symbol,
                    r.minute_ms as i64,
                    header.part as i64,
                    header.revision as i64,
                    rec.interval_ms as i64,
                    rec.observed_minutes as i64,
                    r.price_scale as i64,
                    r.qty_scale as i64,
                    encode_u64(r.tick_units),
                    encode_opt_u64(r.order_tick_units),
                    encode_u64(r.open),
                    encode_u64(r.high),
                    encode_u64(r.low),
                    encode_u64(r.close),
                    r.open_ms as i64,
                    r.close_ms as i64,
                    encode_u128(r.buy),
                    encode_u128(r.sell),
                    encode_u128(r.quote),
                    encode_u64(r.count),
                    encode_u64(r.first_id),
                    encode_u64(r.last_id),
                    r.off_order_tick_count as i64,
                    r.metadata_epoch as i64,
                    q.to_code() as i64,
                    if r.verified_zero_activity { 1i64 } else { 0i64 },
                    r.first_recv_ms.map(|v| v as i64),
                    r.last_recv_ms.map(|v| v as i64),
                ])?;
            }
        } else {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO profile_rows(
                    lane, shard, boot_id, symbol, start_ms, part, revision,
                    interval_ms, observed_minutes, price_scale, qty_scale,
                    tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                    open_ms, close_ms, buy_u, sell_u, quote_u, agg_count,
                    first_id, last_id, off_tick_count, metadata_epoch, quality_code,
                    verified_zero, first_recv_ms, last_recv_ms, profile_available, levels_blob
                ) VALUES(
                    ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,
                    ?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33
                )",
            )?;
            for rec in &records {
                let r = &rec.row;
                let q = QualityStatus::from_row_str(&r.quality)?;
                let blob: Option<Vec<u8>> = if rec.profile_available && !r.levels.is_empty() {
                    Some(encode_levels_compact(&r.levels)?)
                } else {
                    None
                };
                stmt.execute(params![
                    &header.lane,
                    header.shard as i64,
                    &boot_bytes,
                    &r.symbol,
                    r.minute_ms as i64,
                    header.part as i64,
                    header.revision as i64,
                    rec.interval_ms as i64,
                    rec.observed_minutes as i64,
                    r.price_scale as i64,
                    r.qty_scale as i64,
                    encode_u64(r.tick_units),
                    encode_opt_u64(r.order_tick_units),
                    encode_u64(r.open),
                    encode_u64(r.high),
                    encode_u64(r.low),
                    encode_u64(r.close),
                    r.open_ms as i64,
                    r.close_ms as i64,
                    encode_u128(r.buy),
                    encode_u128(r.sell),
                    encode_u128(r.quote),
                    encode_u64(r.count),
                    encode_u64(r.first_id),
                    encode_u64(r.last_id),
                    r.off_order_tick_count as i64,
                    r.metadata_epoch as i64,
                    q.to_code() as i64,
                    if r.verified_zero_activity { 1i64 } else { 0i64 },
                    r.first_recv_ms.map(|v| v as i64),
                    r.last_recv_ms.map(|v| v as i64),
                    if rec.profile_available { 1i64 } else { 0i64 },
                    blob,
                ])?;
            }
        }

        let any_off_tick = records.iter().any(|r| r.row.off_order_tick_count > 0);
        tx.execute(
            "INSERT INTO receipts(
                shard, boot_id, lane, start_ms, end_ms, part, revision, expected_parts,
                segment_id, sha256, compressed_bytes, row_count, metadata_epoch,
                quality_code, seal_ms, publish_ms, ingest_ms, has_off_tick
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
            params![
                header.shard as i64,
                &boot_bytes,
                &header.lane,
                header.start_ms as i64,
                header.end_ms as i64,
                header.part as i64,
                header.revision as i64,
                header.expected_parts as i64,
                &header.id,
                &sha_bytes,
                gzip_bytes.len() as i64,
                records.len() as i64,
                header.metadata_epoch as i64,
                header.quality.to_code() as i64,
                header.seal_ms as i64,
                header.publish_ms as i64,
                now_ms as i64,
                if any_off_tick || header.has_off_tick_prices { 1i64 } else { 0i64 },
            ],
        )?;

        tx.execute(
            "INSERT OR REPLACE INTO coverage_intervals(shard, lane, boot_id, start_ms, end_ms, status)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                header.shard as i64,
                &header.lane,
                &boot_bytes,
                header.start_ms as i64,
                header.end_ms as i64,
                if header.quality == QualityStatus::Partial { "partial" } else { "covered" }
            ],
        )?;

        // Mark previously recorded missing/deferred gaps that match this window as resolved.
        tx.execute(
            "UPDATE gaps SET resolved=1
             WHERE shard=?1 AND lane=?2 AND start_ms>=?3 AND end_ms<=?4
               AND reason IN ('not_received','budget_deferred','server_unavailable','evicted_mid_pack')",
            params![
                header.shard as i64,
                &header.lane,
                header.start_ms as i64,
                header.end_ms as i64
            ],
        )?;

        // Increment monotonic DB generation.
        let next_gen = tx
            .query_row("SELECT value FROM meta WHERE key='generation'", [], |r| r.get::<_, String>(0))
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        tx.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('generation', ?1)",
            params![next_gen.to_string()],
        )?;

        let rows_count = records.len();
        tx.commit()?;
        Ok(IngestOutcome::Accepted { rows: rows_count })
    }

    /// Query rows cleanly with exact `u64`/`u128` decoding and optional sparse ladder inflation.
    pub fn query_rows(
        &self,
        lane: &str,
        symbol: Option<&str>,
        start_ms: u64,
        end_ms: u64,
        include_levels: bool,
        limit: usize,
    ) -> Result<(Vec<StoredRow>, bool)> {
        ensure!(end_ms > start_ms, "end_ms must exceed start_ms");
        let fetch_limit = (limit + 1) as i64;
        let mut out = Vec::new();
        if lane == "flow" {
            let sql = if symbol.is_some() {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms
                 FROM flow_rows
                 WHERE symbol=?1 AND start_ms>=?2 AND start_ms<?3
                 ORDER BY start_ms, shard, boot_id, part, revision LIMIT ?4"
            } else {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms
                 FROM flow_rows
                 WHERE start_ms>=?1 AND start_ms<?2
                 ORDER BY start_ms, symbol, shard, boot_id, part, revision LIMIT ?3"
            };
            let mut stmt = self.conn.prepare(sql)?;
            let mut rows = if let Some(sym) = symbol {
                stmt.query(params![sym, start_ms as i64, end_ms as i64, fetch_limit])?
            } else {
                stmt.query(params![start_ms as i64, end_ms as i64, fetch_limit])?
            };
            while let Some(r) = rows.next()? {
                let boot_raw: Vec<u8> = r.get(1)?;
                out.push(StoredRow {
                    shard: r.get::<_, i64>(0)? as u8,
                    boot_id: bytes_to_hex(&boot_raw),
                    lane: "flow".into(),
                    symbol: r.get(2)?,
                    start_ms: r.get::<_, i64>(3)? as u64,
                    part: r.get::<_, i64>(4)? as u16,
                    revision: r.get::<_, i64>(5)? as u16,
                    interval_ms: r.get::<_, i64>(6)? as u64,
                    observed_minutes: r.get::<_, i64>(7)? as u32,
                    price_scale: r.get::<_, i64>(8)? as u32,
                    qty_scale: r.get::<_, i64>(9)? as u32,
                    tick_units: decode_u64(r.get_ref(10)?)?,
                    order_tick_units: decode_opt_u64(r.get_ref(11)?)?,
                    open: decode_u64(r.get_ref(12)?)?,
                    high: decode_u64(r.get_ref(13)?)?,
                    low: decode_u64(r.get_ref(14)?)?,
                    close: decode_u64(r.get_ref(15)?)?,
                    open_ms: r.get::<_, i64>(16)? as u64,
                    close_ms: r.get::<_, i64>(17)? as u64,
                    buy: decode_u128(r.get_ref(18)?)?,
                    sell: decode_u128(r.get_ref(19)?)?,
                    quote: decode_u128(r.get_ref(20)?)?,
                    count: decode_u64(r.get_ref(21)?)?,
                    first_id: decode_u64(r.get_ref(22)?)?,
                    last_id: decode_u64(r.get_ref(23)?)?,
                    off_order_tick_count: r.get::<_, i64>(24)? as u64,
                    metadata_epoch: r.get::<_, i64>(25)? as u32,
                    quality: QualityStatus::from_code(r.get::<_, i64>(26)? as u8)
                        .unwrap_or(QualityStatus::Unknown),
                    verified_zero_activity: r.get::<_, i64>(27)? != 0,
                    first_recv_ms: r.get::<_, Option<i64>>(28)?.map(|v| v as u64),
                    last_recv_ms: r.get::<_, Option<i64>>(29)?.map(|v| v as u64),
                    profile_available: false,
                    levels: Vec::new(),
                });
            }
        } else {
            let sql = if symbol.is_some() {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms,
                        profile_available, levels_blob
                 FROM profile_rows
                 WHERE lane=?1 AND symbol=?2 AND start_ms>=?3 AND start_ms<?4
                 ORDER BY start_ms, shard, boot_id, part, revision LIMIT ?5"
            } else {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms,
                        profile_available, levels_blob
                 FROM profile_rows
                 WHERE lane=?1 AND start_ms>=?2 AND start_ms<?3
                 ORDER BY start_ms, symbol, shard, boot_id, part, revision LIMIT ?4"
            };
            let mut stmt = self.conn.prepare(sql)?;
            let mut rows = if let Some(sym) = symbol {
                stmt.query(params![lane, sym, start_ms as i64, end_ms as i64, fetch_limit])?
            } else {
                stmt.query(params![lane, start_ms as i64, end_ms as i64, fetch_limit])?
            };
            while let Some(r) = rows.next()? {
                let boot_raw: Vec<u8> = r.get(1)?;
                let prof_avail = r.get::<_, i64>(30)? != 0;
                let levels = if include_levels && prof_avail {
                    let blob: Option<Vec<u8>> = r.get(31)?;
                    match blob {
                        Some(b) => decode_levels_compact(&b)?,
                        None => Vec::new(),
                    }
                } else {
                    Vec::new()
                };
                out.push(StoredRow {
                    shard: r.get::<_, i64>(0)? as u8,
                    boot_id: bytes_to_hex(&boot_raw),
                    lane: lane.into(),
                    symbol: r.get(2)?,
                    start_ms: r.get::<_, i64>(3)? as u64,
                    part: r.get::<_, i64>(4)? as u16,
                    revision: r.get::<_, i64>(5)? as u16,
                    interval_ms: r.get::<_, i64>(6)? as u64,
                    observed_minutes: r.get::<_, i64>(7)? as u32,
                    price_scale: r.get::<_, i64>(8)? as u32,
                    qty_scale: r.get::<_, i64>(9)? as u32,
                    tick_units: decode_u64(r.get_ref(10)?)?,
                    order_tick_units: decode_opt_u64(r.get_ref(11)?)?,
                    open: decode_u64(r.get_ref(12)?)?,
                    high: decode_u64(r.get_ref(13)?)?,
                    low: decode_u64(r.get_ref(14)?)?,
                    close: decode_u64(r.get_ref(15)?)?,
                    open_ms: r.get::<_, i64>(16)? as u64,
                    close_ms: r.get::<_, i64>(17)? as u64,
                    buy: decode_u128(r.get_ref(18)?)?,
                    sell: decode_u128(r.get_ref(19)?)?,
                    quote: decode_u128(r.get_ref(20)?)?,
                    count: decode_u64(r.get_ref(21)?)?,
                    first_id: decode_u64(r.get_ref(22)?)?,
                    last_id: decode_u64(r.get_ref(23)?)?,
                    off_order_tick_count: r.get::<_, i64>(24)? as u64,
                    metadata_epoch: r.get::<_, i64>(25)? as u32,
                    quality: QualityStatus::from_code(r.get::<_, i64>(26)? as u8)
                        .unwrap_or(QualityStatus::Unknown),
                    verified_zero_activity: r.get::<_, i64>(27)? != 0,
                    first_recv_ms: r.get::<_, Option<i64>>(28)?.map(|v| v as u64),
                    last_recv_ms: r.get::<_, Option<i64>>(29)?.map(|v| v as u64),
                    profile_available: prof_avail,
                    levels,
                });
            }
        }
        let truncated = out.len() > limit;
        if truncated {
            out.truncate(limit);
        }
        Ok((out, truncated))
    }

    /// Stream rows one at a time via a closure — O(1) memory for 517-symbol broad scans.
    pub fn stream_rows<F>(
        &self,
        lane: &str,
        symbol: Option<&str>,
        start_ms: u64,
        end_ms: u64,
        include_levels: bool,
        limit: Option<usize>,
        mut on_row: F,
    ) -> Result<(u64, bool)>
    where
        F: FnMut(StoredRow) -> Result<()>,
    {
        ensure!(end_ms > start_ms, "end_ms must exceed start_ms");
        let fetch_limit = limit.map(|l| (l.saturating_add(1)) as i64).unwrap_or(-1);
        let mut emitted = 0u64;
        let mut truncated = false;
        let max_rows = limit.map(|l| l as u64);
        if lane == "flow" {
            let sql = if symbol.is_some() {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms
                 FROM flow_rows
                 WHERE symbol=?1 AND start_ms>=?2 AND start_ms<?3
                 ORDER BY start_ms, shard, boot_id, part, revision LIMIT ?4"
            } else {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms
                 FROM flow_rows
                 WHERE start_ms>=?1 AND start_ms<?2
                 ORDER BY start_ms, symbol, shard, boot_id, part, revision LIMIT ?3"
            };
            let mut stmt = self.conn.prepare(sql)?;
            let mut rows = if let Some(sym) = symbol {
                stmt.query(params![sym, start_ms as i64, end_ms as i64, fetch_limit])?
            } else {
                stmt.query(params![start_ms as i64, end_ms as i64, fetch_limit])?
            };
            while let Some(r) = rows.next()? {
                if max_rows.is_some_and(|m| emitted >= m) {
                    truncated = true;
                    break;
                }
                let boot_raw: Vec<u8> = r.get(1)?;
                on_row(StoredRow {
                    shard: r.get::<_, i64>(0)? as u8,
                    boot_id: bytes_to_hex(&boot_raw),
                    lane: "flow".into(),
                    symbol: r.get(2)?,
                    start_ms: r.get::<_, i64>(3)? as u64,
                    part: r.get::<_, i64>(4)? as u16,
                    revision: r.get::<_, i64>(5)? as u16,
                    interval_ms: r.get::<_, i64>(6)? as u64,
                    observed_minutes: r.get::<_, i64>(7)? as u32,
                    price_scale: r.get::<_, i64>(8)? as u32,
                    qty_scale: r.get::<_, i64>(9)? as u32,
                    tick_units: decode_u64(r.get_ref(10)?)?,
                    order_tick_units: decode_opt_u64(r.get_ref(11)?)?,
                    open: decode_u64(r.get_ref(12)?)?,
                    high: decode_u64(r.get_ref(13)?)?,
                    low: decode_u64(r.get_ref(14)?)?,
                    close: decode_u64(r.get_ref(15)?)?,
                    open_ms: r.get::<_, i64>(16)? as u64,
                    close_ms: r.get::<_, i64>(17)? as u64,
                    buy: decode_u128(r.get_ref(18)?)?,
                    sell: decode_u128(r.get_ref(19)?)?,
                    quote: decode_u128(r.get_ref(20)?)?,
                    count: decode_u64(r.get_ref(21)?)?,
                    first_id: decode_u64(r.get_ref(22)?)?,
                    last_id: decode_u64(r.get_ref(23)?)?,
                    off_order_tick_count: r.get::<_, i64>(24)? as u64,
                    metadata_epoch: r.get::<_, i64>(25)? as u32,
                    quality: QualityStatus::from_code(r.get::<_, i64>(26)? as u8)
                        .unwrap_or(QualityStatus::Unknown),
                    verified_zero_activity: r.get::<_, i64>(27)? != 0,
                    first_recv_ms: r.get::<_, Option<i64>>(28)?.map(|v| v as u64),
                    last_recv_ms: r.get::<_, Option<i64>>(29)?.map(|v| v as u64),
                    profile_available: false,
                    levels: Vec::new(),
                })?;
                emitted += 1;
            }
        } else {
            let sql = if symbol.is_some() {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms,
                        profile_available, levels_blob
                 FROM profile_rows
                 WHERE lane=?1 AND symbol=?2 AND start_ms>=?3 AND start_ms<?4
                 ORDER BY start_ms, shard, boot_id, part, revision LIMIT ?5"
            } else {
                "SELECT shard, boot_id, symbol, start_ms, part, revision, interval_ms, observed_minutes,
                        price_scale, qty_scale, tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                        open_ms, close_ms, buy_u, sell_u, quote_u, agg_count, first_id, last_id,
                        off_tick_count, metadata_epoch, quality_code, verified_zero, first_recv_ms, last_recv_ms,
                        profile_available, levels_blob
                 FROM profile_rows
                 WHERE lane=?1 AND start_ms>=?2 AND start_ms<?3
                 ORDER BY start_ms, symbol, shard, boot_id, part, revision LIMIT ?4"
            };
            let mut stmt = self.conn.prepare(sql)?;
            let mut rows = if let Some(sym) = symbol {
                stmt.query(params![lane, sym, start_ms as i64, end_ms as i64, fetch_limit])?
            } else {
                stmt.query(params![lane, start_ms as i64, end_ms as i64, fetch_limit])?
            };
            while let Some(r) = rows.next()? {
                if max_rows.is_some_and(|m| emitted >= m) {
                    truncated = true;
                    break;
                }
                let boot_raw: Vec<u8> = r.get(1)?;
                let prof_avail = r.get::<_, i64>(30)? != 0;
                let levels = if include_levels && prof_avail {
                    let blob: Option<Vec<u8>> = r.get(31)?;
                    match blob {
                        Some(b) => decode_levels_compact(&b)?,
                        None => Vec::new(),
                    }
                } else {
                    Vec::new()
                };
                on_row(StoredRow {
                    shard: r.get::<_, i64>(0)? as u8,
                    boot_id: bytes_to_hex(&boot_raw),
                    lane: lane.into(),
                    symbol: r.get(2)?,
                    start_ms: r.get::<_, i64>(3)? as u64,
                    part: r.get::<_, i64>(4)? as u16,
                    revision: r.get::<_, i64>(5)? as u16,
                    interval_ms: r.get::<_, i64>(6)? as u64,
                    observed_minutes: r.get::<_, i64>(7)? as u32,
                    price_scale: r.get::<_, i64>(8)? as u32,
                    qty_scale: r.get::<_, i64>(9)? as u32,
                    tick_units: decode_u64(r.get_ref(10)?)?,
                    order_tick_units: decode_opt_u64(r.get_ref(11)?)?,
                    open: decode_u64(r.get_ref(12)?)?,
                    high: decode_u64(r.get_ref(13)?)?,
                    low: decode_u64(r.get_ref(14)?)?,
                    close: decode_u64(r.get_ref(15)?)?,
                    open_ms: r.get::<_, i64>(16)? as u64,
                    close_ms: r.get::<_, i64>(17)? as u64,
                    buy: decode_u128(r.get_ref(18)?)?,
                    sell: decode_u128(r.get_ref(19)?)?,
                    quote: decode_u128(r.get_ref(20)?)?,
                    count: decode_u64(r.get_ref(21)?)?,
                    first_id: decode_u64(r.get_ref(22)?)?,
                    last_id: decode_u64(r.get_ref(23)?)?,
                    off_order_tick_count: r.get::<_, i64>(24)? as u64,
                    metadata_epoch: r.get::<_, i64>(25)? as u32,
                    quality: QualityStatus::from_code(r.get::<_, i64>(26)? as u8)
                        .unwrap_or(QualityStatus::Unknown),
                    verified_zero_activity: r.get::<_, i64>(27)? != 0,
                    first_recv_ms: r.get::<_, Option<i64>>(28)?.map(|v| v as u64),
                    last_recv_ms: r.get::<_, Option<i64>>(29)?.map(|v| v as u64),
                    profile_available: prof_avail,
                    levels,
                })?;
                emitted += 1;
            }
        }
        Ok((emitted, truncated))
    }

    /// Lookup `(expected_parts, distinct_present_parts)` from `receipts` for `(shard, boot_id, start_ms)`
    /// in a lane window so single-symbol queries accurately detect split-segment completeness.
    pub fn part_completeness_map(
        &self,
        lane: &str,
        start_ms: u64,
        end_ms: u64,
    ) -> Result<BTreeMap<(u8, String, u64), (u16, u16)>> {
        let mut stmt = self.conn.prepare(
            "SELECT shard, boot_id, start_ms, MAX(expected_parts), COUNT(DISTINCT part)
             FROM receipts
             WHERE lane=?1 AND end_ms>?2 AND start_ms<?3
             GROUP BY shard, boot_id, start_ms",
        )?;
        let rows = stmt.query_map(params![lane, start_ms as i64, end_ms as i64], |r| {
            let boot_b: Vec<u8> = r.get(1)?;
            Ok((
                (r.get::<_, i64>(0)? as u8, bytes_to_hex(&boot_b), r.get::<_, i64>(2)? as u64),
                (r.get::<_, i64>(3)? as u16, r.get::<_, i64>(4)? as u16),
            ))
        })?;
        let mut out = BTreeMap::new();
        for item in rows {
            let (k, (exp, present)) = item?;
            out.insert(k, (exp.max(1), present));
        }
        Ok(out)
    }

    /// Proactive retention & disk-ceiling recovery (ALWAYS runs before refusing writes!).
    /// Includes clock-jump guard so a bogus wall-clock jump never wipes valid data.
    pub fn run_retention(&mut self, cfg: &PluginConfig, now_ms: u64) -> Result<u64> {
        // Clock jump guard.
        let last_wall: Option<u64> = self
            .conn
            .query_row("SELECT value FROM meta WHERE key='last_trusted_wall_ms'", [], |r| r.get::<_, String>(0))
            .optional()?
            .and_then(|s| s.parse().ok());
        if let Some(prev) = last_wall {
            if now_ms.saturating_add(60_000) < prev || now_ms > prev.saturating_add(30 * DAY_MS) {
                self.conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES('clock_jump_detected', ?1)",
                    params![format!("prev={prev} now={now_ms}")],
                )?;
                return Ok(0); // Refuse age pruning on suspicious clock jump!
            }
        }
        self.conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('last_trusted_wall_ms', ?1)",
            params![now_ms.max(last_wall.unwrap_or(0)).to_string()],
        )?;

        let mut total_deleted = 0u64;
        total_deleted += self.prune_by_age(&cfg.retention, now_ms)?;

        // Disk ceiling recovery: prune lowest-value oldest data in batches if still over soft/hard cap.
        let mut disk = self.disk_stats();
        if disk.total_bytes > cfg.soft_disk_bytes || disk.free_bytes < cfg.free_space_floor_bytes {
            // Order: focus -> benchmark -> profile -> flow -> daily (preserve compact daily summaries longest!)
            for lane in ["focus", "benchmark", "profile", "flow", "daily"] {
                let mut guard = 0;
                while (disk.total_bytes > cfg.soft_disk_bytes
                    || disk.free_bytes < cfg.free_space_floor_bytes)
                    && guard < 64
                {
                    let n = self.prune_oldest_batch(lane, 24 * 3_600_000, now_ms, "disk_pressure")?;
                    if n == 0 {
                        break;
                    }
                    total_deleted += n;
                    let _ = self.checkpoint_if_needed(1)?;
                    disk = self.disk_stats();
                    guard += 1;
                }
            }
        }
        let _ = self.checkpoint_if_needed(cfg.wal_checkpoint_bytes);
        Ok(total_deleted)
    }

    fn prune_by_age(&mut self, ret: &RetentionPolicy, now_ms: u64) -> Result<u64> {
        let mut total = 0u64;
        let tx = self.conn.transaction()?;
        for lane in ["flow", "profile", "benchmark", "focus", "daily"] {
            let cutoff = now_ms.saturating_sub(ret.age_ms_for_lane(lane));
            let rows_del = if lane == "flow" {
                tx.execute("DELETE FROM flow_rows WHERE start_ms < ?1", params![cutoff as i64])?
            } else {
                tx.execute(
                    "DELETE FROM profile_rows WHERE lane=?1 AND start_ms < ?2",
                    params![lane, cutoff as i64],
                )?
            };
            let rec_del = tx.execute(
                "DELETE FROM receipts WHERE lane=?1 AND start_ms < ?2",
                params![lane, cutoff as i64],
            )?;
            let _ = tx.execute(
                "DELETE FROM coverage_intervals WHERE lane=?1 AND start_ms < ?2",
                params![lane, cutoff as i64],
            )?;
            if lane == "daily" {
                let _ = tx.execute(
                    "DELETE FROM daily_lineage WHERE day_ms < ?1",
                    params![cutoff as i64],
                )?;
            }
            if rows_del > 0 || rec_del > 0 {
                tx.execute(
                    "INSERT INTO retention_events(ts_ms, lane, reason, rows_deleted, receipts_deleted, cutoff_ms)
                     VALUES(?1, ?2, 'age', ?3, ?4, ?5)",
                    params![now_ms as i64, lane, rows_del as i64, rec_del as i64, cutoff as i64],
                )?;
                total += rows_del as u64;
            }
        }
        let meta_cutoff = now_ms.saturating_sub(ret.metadata_days * DAY_MS);
        tx.execute("DELETE FROM gaps WHERE end_ms < ?1", params![meta_cutoff as i64])?;
        tx.execute("DELETE FROM bandwidth_journal WHERE ts_ms < ?1", params![meta_cutoff as i64])?;
        tx.execute("DELETE FROM retention_events WHERE ts_ms < ?1", params![meta_cutoff as i64])?;
        tx.execute("DELETE FROM quarantine_events WHERE ts_ms < ?1", params![meta_cutoff as i64])?;
        tx.commit()?;
        Ok(total)
    }

    fn prune_oldest_batch(
        &mut self,
        lane: &str,
        step_ms: u64,
        now_ms: u64,
        reason: &str,
    ) -> Result<u64> {
        let oldest: Option<u64> = if lane == "flow" {
            self.conn
                .query_row("SELECT MIN(start_ms) FROM flow_rows", [], |r| r.get::<_, Option<i64>>(0))?
                .map(|v| v as u64)
        } else {
            self.conn
                .query_row(
                    "SELECT MIN(start_ms) FROM profile_rows WHERE lane=?1",
                    params![lane],
                    |r| r.get::<_, Option<i64>>(0),
                )?
                .map(|v| v as u64)
        };
        let Some(min_ms) = oldest else {
            return Ok(0);
        };
        let cutoff = min_ms.saturating_add(step_ms);
        let tx = self.conn.transaction()?;
        let rows_del = if lane == "flow" {
            tx.execute("DELETE FROM flow_rows WHERE start_ms < ?1", params![cutoff as i64])?
        } else {
            tx.execute(
                "DELETE FROM profile_rows WHERE lane=?1 AND start_ms < ?2",
                params![lane, cutoff as i64],
            )?
        };
        let rec_del = tx.execute(
            "DELETE FROM receipts WHERE lane=?1 AND start_ms < ?2",
            params![lane, cutoff as i64],
        )?;
        tx.execute(
            "INSERT INTO retention_events(ts_ms, lane, reason, rows_deleted, receipts_deleted, cutoff_ms)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![now_ms as i64, lane, reason, rows_del as i64, rec_del as i64, cutoff as i64],
        )?;
        if rows_del > 0 {
            tx.execute(
                "INSERT OR IGNORE INTO gaps(shard, lane, start_ms, end_ms, reason, detail, recorded_ms, resolved)
                 VALUES(0, ?1, ?2, ?3, 'expired_local', ?4, ?5, 0)",
                params![lane, min_ms as i64, cutoff as i64, reason, now_ms as i64],
            )?;
        }
        tx.commit()?;
        Ok(rows_del as u64)
    }

    /// Incremental dirty-day `daily` rollup builder. Uses exact SHA-256 lineage over
    /// sorted source `(start_ms, part, revision, receipt_sha256)` + `source_lane` so
    /// BTC/ETH benchmark fallback never triggers redundant rebuilds!
    pub fn build_dirty_daily_rollups(&mut self, now_ms: u64) -> Result<u64> {
        let day_now = now_ms / DAY_MS * DAY_MS;
        let min_day = day_now.saturating_sub(7 * DAY_MS);
        let candidates: Vec<(u8, Vec<u8>, String, u64)> = {
            let mut stmt = self.conn.prepare(
                "SELECT DISTINCT shard, boot_id, symbol, (start_ms / ?1) * ?1 AS day_ms
                 FROM profile_rows
                 WHERE lane='profile' AND start_ms >= ?2 AND start_ms < ?3",
            )?;
            let rows = stmt.query_map(params![DAY_MS as i64, min_day as i64, day_now as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)? as u8,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)? as u64,
                ))
            })?;
            let mut v = Vec::new();
            for r in rows {
                v.push(r?);
            }
            v
        };

        let mut built = 0u64;
        for (shard, boot_bytes, symbol, day_ms) in candidates {
            let day_end = day_ms + DAY_MS;
            let (source_lane, prof_rows) = self.load_day_rows("profile", shard, &boot_bytes, &symbol, day_ms, day_end)?;
            let (chosen_lane, rows) = if matches!(symbol.as_str(), "BTCUSDT" | "ETHUSDT")
                && prof_rows.iter().map(|r| r.observed_minutes).sum::<u32>() < 1440
            {
                let (bl, bench_rows) =
                    self.load_day_rows("benchmark", shard, &boot_bytes, &symbol, day_ms, day_end)?;
                let p_mins: u32 = prof_rows.iter().map(|r| r.observed_minutes).sum();
                let b_mins: u32 = bench_rows.iter().map(|r| r.observed_minutes).sum();
                if b_mins > p_mins && bench_rows.iter().all(|r| r.profile_available) {
                    (bl, bench_rows)
                } else {
                    (source_lane, prof_rows)
                }
            } else {
                (source_lane, prof_rows)
            };
            if rows.is_empty() {
                continue;
            }
            let digest = compute_symbol_rows_digest(chosen_lane, &rows);
            let existing: Option<(String, Vec<u8>)> = self
                .conn
                .query_row(
                    "SELECT source_lane, source_digest FROM daily_lineage
                     WHERE shard=?1 AND boot_id=?2 AND symbol=?3 AND day_ms=?4",
                    params![shard as i64, &boot_bytes, &symbol, day_ms as i64],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if existing.is_some_and(|(l, d)| l == chosen_lane && d == digest) {
                continue; // Unchanged lineage — skip O(1)!
            }

            // Merge exact 4-tuple levels losslessly with checked arithmetic.
            let mut merged: BTreeMap<u64, (u128, u128, u64)> = BTreeMap::new();
            let (mut buy, mut sell, mut quote, mut count, mut obs_mins, mut off_tick) =
                (0u128, 0u128, 0u128, 0u64, 0u32, 0u64);
            let mut avail = true;
            let mut contiguous = true;
            let first = &rows[0];
            let last = &rows[rows.len() - 1];
            let (mut high, mut low) = (first.high, first.low);
            let mut prev_end = day_ms;
            let mut prev_id: Option<u64> = None;
            let mut mixed_grid = false;
            for r in &rows {
                if r.price_scale != first.price_scale
                    || r.qty_scale != first.qty_scale
                    || r.tick_units != first.tick_units
                {
                    mixed_grid = true;
                    break;
                }
                if r.start_ms != prev_end
                    || r.quality != QualityStatus::ObservedContiguous
                    || prev_id.is_some_and(|p| p.checked_add(1) != Some(r.first_id))
                {
                    contiguous = false;
                }
                prev_end = r.start_ms + r.interval_ms;
                prev_id = Some(r.last_id);
                high = high.max(r.high);
                low = low.min(r.low);
                buy = buy.checked_add(r.buy).context("daily buy overflow")?;
                sell = sell.checked_add(r.sell).context("daily sell overflow")?;
                quote = quote.checked_add(r.quote).context("daily quote overflow")?;
                count = count.checked_add(r.count).context("daily count overflow")?;
                obs_mins = obs_mins.checked_add(r.observed_minutes).context("daily minutes overflow")?;
                off_tick = off_tick.checked_add(r.off_order_tick_count).context("daily off_tick overflow")?;
                avail &= r.profile_available;
                if avail {
                    for &(p, b, s, n) in &r.levels {
                        let e = merged.entry(p).or_default();
                        e.0 = e.0.checked_add(b).context("daily level buy overflow")?;
                        e.1 = e.1.checked_add(s).context("daily level sell overflow")?;
                        e.2 = e.2.checked_add(n).context("daily level count overflow")?;
                    }
                }
            }
            if mixed_grid {
                continue; // Do not silently blend mismatched metadata grids into one daily row!
            }
            contiguous &= obs_mins == 1440 && prev_end == day_end;
            let levels_blob = if avail && !merged.is_empty() {
                let lv: Vec<PriceLevel> = merged.into_iter().map(|(p, (b, s, n))| (p, b, s, n)).collect();
                Some(encode_levels_compact(&lv)?)
            } else {
                None
            };
            let q = if contiguous {
                QualityStatus::ObservedContiguous
            } else {
                QualityStatus::Partial
            };
            let tx = self.conn.transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO profile_rows(
                    lane, shard, boot_id, symbol, start_ms, part, revision,
                    interval_ms, observed_minutes, price_scale, qty_scale,
                    tick_units, order_tick_units, open_u, high_u, low_u, close_u,
                    open_ms, close_ms, buy_u, sell_u, quote_u, agg_count,
                    first_id, last_id, off_tick_count, metadata_epoch, quality_code,
                    verified_zero, first_recv_ms, last_recv_ms, profile_available, levels_blob
                ) VALUES('daily',?1,?2,?3,?4,0,0,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,0,NULL,NULL,?26,?27)",
                params![
                    shard as i64,
                    &boot_bytes,
                    &symbol,
                    day_ms as i64,
                    DAY_MS as i64,
                    obs_mins as i64,
                    first.price_scale as i64,
                    first.qty_scale as i64,
                    encode_u64(first.tick_units),
                    encode_opt_u64(first.order_tick_units),
                    encode_u64(first.open),
                    encode_u64(high),
                    encode_u64(low),
                    encode_u64(last.close),
                    first.open_ms as i64,
                    last.close_ms as i64,
                    encode_u128(buy),
                    encode_u128(sell),
                    encode_u128(quote),
                    encode_u64(count),
                    encode_u64(first.first_id),
                    encode_u64(last.last_id),
                    off_tick as i64,
                    last.metadata_epoch as i64,
                    q.to_code() as i64,
                    if avail && levels_blob.is_some() { 1i64 } else { 0i64 },
                    levels_blob,
                ],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO daily_lineage(shard, boot_id, symbol, day_ms, source_lane, source_digest, source_records, built_ms)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    shard as i64,
                    &boot_bytes,
                    &symbol,
                    day_ms as i64,
                    chosen_lane,
                    &digest,
                    rows.len() as i64,
                    now_ms as i64
                ],
            )?;
            tx.commit()?;
            built += 1;
        }
        Ok(built)
    }

    fn load_day_rows<'a>(
        &self,
        lane: &'a str,
        shard: u8,
        boot_bytes: &[u8],
        symbol: &str,
        start_ms: u64,
        end_ms: u64,
    ) -> Result<(&'a str, Vec<StoredRow>)> {
        let mut stmt = self.conn.prepare(
            "SELECT interval_ms, observed_minutes, price_scale, qty_scale, tick_units, order_tick_units,
                    open_u, high_u, low_u, close_u, open_ms, close_ms, buy_u, sell_u, quote_u, agg_count,
                    first_id, last_id, off_tick_count, metadata_epoch, quality_code, profile_available, levels_blob,
                    start_ms, part, revision
             FROM profile_rows
             WHERE lane=?1 AND shard=?2 AND boot_id=?3 AND symbol=?4 AND start_ms>=?5 AND start_ms<?6
             ORDER BY start_ms, part, revision",
        )?;
        let rows = stmt.query_map(
            params![lane, shard as i64, boot_bytes, symbol, start_ms as i64, end_ms as i64],
            |r| {
                let avail = r.get::<_, i64>(21)? != 0;
                let blob: Option<Vec<u8>> = r.get(22)?;
                let levels = match (avail, blob) {
                    (true, Some(b)) => decode_levels_compact(&b).unwrap_or_default(),
                    _ => Vec::new(),
                };
                Ok(StoredRow {
                    shard,
                    boot_id: bytes_to_hex(boot_bytes),
                    lane: lane.into(),
                    symbol: symbol.into(),
                    start_ms: r.get::<_, i64>(23)? as u64,
                    part: r.get::<_, i64>(24)? as u16,
                    revision: r.get::<_, i64>(25)? as u16,
                    interval_ms: r.get::<_, i64>(0)? as u64,
                    observed_minutes: r.get::<_, i64>(1)? as u32,
                    price_scale: r.get::<_, i64>(2)? as u32,
                    qty_scale: r.get::<_, i64>(3)? as u32,
                    tick_units: decode_u64(r.get_ref(4)?).unwrap_or(1),
                    order_tick_units: decode_opt_u64(r.get_ref(5)?).unwrap_or(None),
                    open: decode_u64(r.get_ref(6)?).unwrap_or(0),
                    high: decode_u64(r.get_ref(7)?).unwrap_or(0),
                    low: decode_u64(r.get_ref(8)?).unwrap_or(0),
                    close: decode_u64(r.get_ref(9)?).unwrap_or(0),
                    open_ms: r.get::<_, i64>(10)? as u64,
                    close_ms: r.get::<_, i64>(11)? as u64,
                    buy: decode_u128(r.get_ref(12)?).unwrap_or(0),
                    sell: decode_u128(r.get_ref(13)?).unwrap_or(0),
                    quote: decode_u128(r.get_ref(14)?).unwrap_or(0),
                    count: decode_u64(r.get_ref(15)?).unwrap_or(0),
                    first_id: decode_u64(r.get_ref(16)?).unwrap_or(0),
                    last_id: decode_u64(r.get_ref(17)?).unwrap_or(0),
                    off_order_tick_count: r.get::<_, i64>(18)? as u64,
                    metadata_epoch: r.get::<_, i64>(19)? as u32,
                    quality: QualityStatus::from_code(r.get::<_, i64>(20)? as u8)
                        .unwrap_or(QualityStatus::Unknown),
                    verified_zero_activity: false,
                    first_recv_ms: None,
                    last_recv_ms: None,
                    profile_available: avail,
                    levels,
                })
            },
        )?;
        // Deduplicate immutable correction revisions: keep only highest revision per (start_ms, part).
        let mut dedup: BTreeMap<(u64, u16), StoredRow> = BTreeMap::new();
        for item in rows {
            let row = item?;
            let key = (row.start_ms, row.part);
            match dedup.get(&key) {
                Some(prev) if prev.revision >= row.revision => {}
                _ => {
                    dedup.insert(key, row);
                }
            }
        }
        Ok((lane, dedup.into_values().collect()))
    }
}

fn compute_symbol_rows_digest(lane: &str, rows: &[StoredRow]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(lane.as_bytes());
    for r in rows {
        hasher.update(r.start_ms.to_be_bytes());
        hasher.update(r.part.to_be_bytes());
        hasher.update(r.revision.to_be_bytes());
        hasher.update(r.buy.to_be_bytes());
        hasher.update(r.sell.to_be_bytes());
        hasher.update(r.quote.to_be_bytes());
        hasher.update(r.count.to_be_bytes());
        hasher.update([r.quality.to_code(), r.profile_available as u8]);
    }
    hasher.finalize().to_vec()
}

/// Placeholder kept only to avoid touching callers if needed.
#[allow(dead_code)]
fn _unused_lineage_marker() {}

fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn cleanup_orphan_temps(db_path: &Path) -> u64 {
    let mut removed = 0u64;
    let Some(parent) = db_path.parent() else {
        return 0;
    };
    let dir = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    if let Ok(iter) = fs::read_dir(dir) {
        for e in iter.flatten() {
            if let Some(n) = e.file_name().to_str() {
                if temp_suffix(n) && e.file_type().is_ok_and(|t| t.is_file()) {
                    if fs::remove_file(e.path()).is_ok() {
                        removed += 1;
                    }
                }
            }
        }
    }
    removed
}

fn init_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS manifests (
            shard INTEGER PRIMARY KEY CHECK (shard IN (0, 1)),
            boot_id TEXT NOT NULL,
            universe_sha256 TEXT NOT NULL,
            metadata_epoch INTEGER NOT NULL,
            updated_ms INTEGER NOT NULL,
            body_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS receipts (
            shard INTEGER NOT NULL,
            boot_id BLOB NOT NULL,
            lane TEXT NOT NULL,
            start_ms INTEGER NOT NULL,
            end_ms INTEGER NOT NULL,
            part INTEGER NOT NULL,
            revision INTEGER NOT NULL,
            expected_parts INTEGER NOT NULL,
            segment_id TEXT NOT NULL UNIQUE,
            sha256 BLOB NOT NULL,
            compressed_bytes INTEGER NOT NULL,
            row_count INTEGER NOT NULL,
            metadata_epoch INTEGER NOT NULL,
            quality_code INTEGER NOT NULL,
            seal_ms INTEGER NOT NULL,
            publish_ms INTEGER NOT NULL,
            ingest_ms INTEGER NOT NULL,
            has_off_tick INTEGER NOT NULL,
            PRIMARY KEY (shard, boot_id, lane, start_ms, part, revision)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_receipts_lane_start ON receipts(lane, start_ms);
        CREATE INDEX IF NOT EXISTS idx_receipts_shard_lane_start ON receipts(shard, lane, start_ms);

        CREATE TABLE IF NOT EXISTS flow_rows (
            shard INTEGER NOT NULL,
            boot_id BLOB NOT NULL,
            symbol TEXT NOT NULL,
            start_ms INTEGER NOT NULL,
            part INTEGER NOT NULL,
            revision INTEGER NOT NULL,
            interval_ms INTEGER NOT NULL,
            observed_minutes INTEGER NOT NULL,
            price_scale INTEGER NOT NULL,
            qty_scale INTEGER NOT NULL,
            tick_units NOT NULL,
            order_tick_units,
            open_u NOT NULL,
            high_u NOT NULL,
            low_u NOT NULL,
            close_u NOT NULL,
            open_ms INTEGER NOT NULL,
            close_ms INTEGER NOT NULL,
            buy_u NOT NULL,
            sell_u NOT NULL,
            quote_u NOT NULL,
            agg_count NOT NULL,
            first_id NOT NULL,
            last_id NOT NULL,
            off_tick_count INTEGER NOT NULL,
            metadata_epoch INTEGER NOT NULL,
            quality_code INTEGER NOT NULL,
            verified_zero INTEGER NOT NULL,
            first_recv_ms INTEGER,
            last_recv_ms INTEGER,
            PRIMARY KEY (symbol, start_ms, shard, boot_id, part, revision)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_flow_start ON flow_rows(start_ms);

        CREATE TABLE IF NOT EXISTS profile_rows (
            lane TEXT NOT NULL,
            shard INTEGER NOT NULL,
            boot_id BLOB NOT NULL,
            symbol TEXT NOT NULL,
            start_ms INTEGER NOT NULL,
            part INTEGER NOT NULL,
            revision INTEGER NOT NULL,
            interval_ms INTEGER NOT NULL,
            observed_minutes INTEGER NOT NULL,
            price_scale INTEGER NOT NULL,
            qty_scale INTEGER NOT NULL,
            tick_units NOT NULL,
            order_tick_units,
            open_u NOT NULL,
            high_u NOT NULL,
            low_u NOT NULL,
            close_u NOT NULL,
            open_ms INTEGER NOT NULL,
            close_ms INTEGER NOT NULL,
            buy_u NOT NULL,
            sell_u NOT NULL,
            quote_u NOT NULL,
            agg_count NOT NULL,
            first_id NOT NULL,
            last_id NOT NULL,
            off_tick_count INTEGER NOT NULL,
            metadata_epoch INTEGER NOT NULL,
            quality_code INTEGER NOT NULL,
            verified_zero INTEGER NOT NULL,
            first_recv_ms INTEGER,
            last_recv_ms INTEGER,
            profile_available INTEGER NOT NULL,
            levels_blob BLOB,
            PRIMARY KEY (lane, symbol, start_ms, shard, boot_id, part, revision)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_profile_lane_start ON profile_rows(lane, start_ms);

        CREATE TABLE IF NOT EXISTS gaps (
            shard INTEGER NOT NULL,
            lane TEXT NOT NULL,
            start_ms INTEGER NOT NULL,
            end_ms INTEGER NOT NULL,
            reason TEXT NOT NULL,
            detail TEXT,
            recorded_ms INTEGER NOT NULL,
            resolved INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (shard, lane, start_ms, end_ms, reason)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS coverage_intervals (
            shard INTEGER NOT NULL,
            lane TEXT NOT NULL,
            boot_id BLOB NOT NULL,
            start_ms INTEGER NOT NULL,
            end_ms INTEGER NOT NULL,
            status TEXT NOT NULL,
            PRIMARY KEY (shard, lane, boot_id, start_ms)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS daily_lineage (
            shard INTEGER NOT NULL,
            boot_id BLOB NOT NULL,
            symbol TEXT NOT NULL,
            day_ms INTEGER NOT NULL,
            source_lane TEXT NOT NULL,
            source_digest BLOB NOT NULL,
            source_records INTEGER NOT NULL,
            built_ms INTEGER NOT NULL,
            PRIMARY KEY (shard, boot_id, symbol, day_ms)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS bandwidth_journal (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            shard INTEGER NOT NULL,
            endpoint TEXT NOT NULL,
            tx_bytes INTEGER NOT NULL,
            rx_bytes INTEGER NOT NULL,
            succeeded INTEGER NOT NULL,
            http_status INTEGER,
            note TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_bw_ts ON bandwidth_journal(ts_ms);

        CREATE TABLE IF NOT EXISTS retention_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            lane TEXT NOT NULL,
            reason TEXT NOT NULL,
            rows_deleted INTEGER NOT NULL,
            receipts_deleted INTEGER NOT NULL,
            cutoff_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS quarantine_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            shard INTEGER NOT NULL,
            lane TEXT NOT NULL,
            segment_id TEXT,
            reason TEXT NOT NULL,
            detail TEXT NOT NULL
        );",
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES('schema_version', ?1)",
        params![SCHEMA_VERSION],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES('generation', '0')",
        [],
    )?;
    Ok(())
}

/// Ensure unused import warnings stay silent if `MINUTE_MS` / `WireRecord` referenced by tests.
#[allow(dead_code)]
fn _proto_refs(_: WireRecord) -> u64 {
    MINUTE_MS
}
