//! Bounded immutable segment journal (V4).
//!
//! Upgrades over V3:
//! - Single-pass streaming SHA-256 during gzip write (eliminates re-reading `.tmp` from disk).
//! - In-memory O(log N) catalog index populated across ALL retained boots on startup.
//! - Eviction watermarks and explicit prior-boot segment accounting.
//! - Support for both V3 `minute-...` and V4 `seg-...-pXXrYY-...` filenames.
//! - Typed `SegmentTooLarge` error so `TierStore` can deterministically split by symbol partition.

use anyhow::{ensure, Context, Result};
use collector_proto::{
    format_v3_segment_id, format_v4_segment_id, parse_segment_id, QualityStatus,
    MAX_SEGMENT_COMPRESSED_BYTES,
};
use flate2::{write::GzEncoder, Compression};
#[cfg(test)]
use jackal_collector::Row;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

pub const MIB: u64 = 1024 * 1024;

#[derive(Debug)]
pub struct SegmentTooLarge {
    pub reserve_bytes: u64,
}
impl std::fmt::Display for SegmentTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "compressed segment exceeded {} byte reservation", self.reserve_bytes)
    }
}
impl std::error::Error for SegmentTooLarge {}

#[derive(Clone, Debug, Serialize)]
pub struct CatalogEntry {
    pub id: String,
    pub lane: String,
    pub boot_id: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub part: u16,
    pub expected_parts: u16,
    pub revision: u16,
    pub seq: u64,
    pub sha256: String,
    pub bytes: u64,
    pub row_count: u32,
    pub seal_ms: u64,
    pub metadata_epoch: u32,
    pub quality: QualityStatus,
    pub has_off_tick_prices: bool,
    pub is_v4_name: bool,
}

#[derive(Clone, Default, Serialize)]
pub struct Stats {
    pub bytes: u64,
    pub retained_segments: u64,
    pub prior_boot_segments: u64,
    pub oldest_minute_ms: Option<u64>,
    pub newest_minute_ms: Option<u64>,
    pub oldest_evicted_through_ms: Option<u64>,
    pub last_eviction_reason: Option<String>,
    pub unmanaged_bytes: u64,
    pub free_bytes: u64,
    pub age_evictions: u64,
    pub capacity_evictions: u64,
    pub free_space_evictions: u64,
    pub orphan_temps_removed: u64,
    pub written: u64,
    pub evicted: u64,
    pub bytes_evicted: u64,
    pub peak_segment_bytes: u64,
    pub max_write_ms: u64,
    pub max_fsync_ms: u64,
    pub catalog_generation: u64,
}

/// Optional metadata supplied by `TierStore` when committing a segment.
#[derive(Clone, Debug)]
pub struct CommitMeta {
    pub end_ms: u64,
    pub part: u16,
    pub expected_parts: u16,
    pub revision: u16,
    pub row_count: u32,
    pub metadata_epoch: u32,
    pub quality: QualityStatus,
    pub has_off_tick_prices: bool,
    pub use_v4_name: bool,
}

fn segment_time(name: &str) -> Option<u64> {
    if let Some(p) = parse_segment_id(name) {
        return Some(p.start_ms);
    }
    // Legacy unhashed `minute-{ts:13}-{boot:32}-{seq:6}.jsonl.gz` recognized for disk
    // accounting/eviction only (never served by `/v1/*` or `/v4/*`).
    let rest = name.strip_prefix("minute-")?.strip_suffix(".jsonl.gz")?;
    let mut parts = rest.split('-');
    let time = parts.next()?;
    let boot = parts.next()?;
    let counter = parts.next()?;
    if parts.next().is_some()
        || time.len() != 13
        || boot.len() != 32
        || counter.len() != 6
        || !time.bytes().all(|b| b.is_ascii_digit())
        || !boot.bytes().all(|b| b.is_ascii_hexdigit())
        || !counter.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    time.parse().ok()
}

fn parse_legacy_disk_segment(name: &str) -> Option<(u64, String, u64)> {
    let rest = name.strip_prefix("minute-")?.strip_suffix(".jsonl.gz")?;
    let mut parts = rest.split('-');
    let time = parts.next()?;
    let boot = parts.next()?;
    let counter = parts.next()?;
    if parts.next().is_some()
        || time.len() != 13
        || boot.len() != 32
        || counter.len() != 6
        || !time.bytes().all(|b| b.is_ascii_digit())
        || !boot.bytes().all(|b| b.is_ascii_hexdigit())
        || !counter.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some((time.parse().ok()?, boot.to_ascii_lowercase(), counter.parse().ok()?))
}

fn is_orphan_temp(name: &str) -> bool {
    let Some(base) = name.strip_suffix(".tmp") else {
        return false;
    };
    if let Some(rest) = base.strip_prefix("minute-").and_then(|s| s.strip_suffix(".jsonl")) {
        let mut p = rest.split('-');
        let (Some(ts), Some(boot), Some(seq)) = (p.next(), p.next(), p.next()) else {
            return false;
        };
        let hash = p.next();
        return p.next().is_none()
            && ts.len() == 13
            && ts.bytes().all(|b| b.is_ascii_digit())
            && boot.len() == 32
            && boot.bytes().all(|b| b.is_ascii_hexdigit())
            && seq.len() == 6
            && seq.bytes().all(|b| b.is_ascii_digit())
            && hash.is_none_or(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    if let Some(rest) = base.strip_prefix("seg-").and_then(|s| s.strip_suffix(".jsonl")) {
        let mut p = rest.split('-');
        let (Some(s), Some(e), Some(boot), Some(pr), Some(seq)) =
            (p.next(), p.next(), p.next(), p.next(), p.next())
        else {
            return false;
        };
        let hash = p.next();
        return p.next().is_none()
            && s.len() == 13
            && e.len() == 13
            && boot.len() == 32
            && pr.starts_with('p')
            && pr.contains('r')
            && seq.len() == 6
            && hash.is_none_or(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    false
}

/// Bound compressed bytes AND compute SHA-256 in a single streaming write pass.
struct HashingBoundedFile {
    file: File,
    remaining: u64,
    hasher: Sha256,
    written: u64,
}
impl Write for HashingBoundedFile {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() as u64 > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "compressed segment reservation exceeded",
            ));
        }
        let n = self.file.write(data)?;
        self.hasher.update(&data[..n]);
        self.remaining -= n as u64;
        self.written += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub struct Journal {
    pub root: PathBuf,
    lane: String,
    #[cfg_attr(not(test), allow(dead_code))]
    default_cadence_ms: u64,
    _lock: File,
    boot: String,
    cap: u64,
    free_floor: u64,
    max_age: u64,
    /// In-memory index keyed by `(start_ms, id)` for deterministic ordered eviction & lookup.
    index: BTreeMap<(u64, String), CatalogEntry>,
    pub stats: Stats,
}

impl Journal {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(
        root: PathBuf,
        boot: String,
        cap: u64,
        free_floor: u64,
        max_age: u64,
    ) -> Result<Self> {
        let lane = root
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("flow")
            .to_owned();
        let default_cadence_ms = collector_proto::lane_cadence_ms(&lane).unwrap_or(60_000);
        Self::new_with_lane(root, lane, default_cadence_ms, boot, cap, free_floor, max_age)
    }

    pub fn new_with_lane(
        root: PathBuf,
        lane: String,
        #[cfg_attr(not(test), allow(dead_code))]
    default_cadence_ms: u64,
        boot: String,
        cap: u64,
        free_floor: u64,
        max_age: u64,
    ) -> Result<Self> {
        ensure!(cap > 0 && max_age > 0, "invalid journal limits");
        ensure!(
            boot.len() == 32 && boot.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid boot"
        );
        fs::create_dir_all(&root)?;
        ensure!(
            !fs::symlink_metadata(&root)?.file_type().is_symlink(),
            "journal root symlink"
        );
        let lock_path = root.join(".journal.lock");
        if let Ok(meta) = fs::symlink_metadata(&lock_path) {
            ensure!(meta.file_type().is_file(), "invalid journal lock");
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        fs2::FileExt::try_lock_exclusive(&lock).context("journal already owned")?;

        let mut stats = Stats::default();
        let mut index = BTreeMap::new();
        let mut total_bytes = 0u64;
        let mut unmanaged_bytes = 0u64;
        let mut prior_boot = 0u64;
        for e in fs::read_dir(&root)? {
            let e = e?;
            let name = e.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !e.file_type()?.is_file() {
                continue;
            }
            if is_orphan_temp(name_str) {
                fs::remove_file(e.path())?;
                stats.orphan_temps_removed += 1;
                continue;
            }
            let len = e.metadata()?.len();
            if let Some(parsed) = parse_segment_id(name_str) {
                total_bytes = total_bytes.checked_add(len).context("storage overflow")?;
                if parsed.boot_id != boot {
                    prior_boot += 1;
                }
                let end_ms = parsed
                    .end_ms
                    .unwrap_or_else(|| parsed.start_ms.saturating_add(default_cadence_ms));
                let seal_ms = e
                    .metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(end_ms);
                let entry = CatalogEntry {
                    id: name_str.to_owned(),
                    lane: lane.clone(),
                    boot_id: parsed.boot_id,
                    start_ms: parsed.start_ms,
                    end_ms,
                    part: parsed.part,
                    expected_parts: parsed.part + 1,
                    revision: parsed.revision,
                    seq: parsed.seq,
                    sha256: parsed.sha256,
                    bytes: len,
                    row_count: 0, // populated lazily on demand for recovered prior-boot files
                    seal_ms,
                    metadata_epoch: 0,
                    quality: QualityStatus::Unknown,
                    has_off_tick_prices: false,
                    is_v4_name: parsed.is_v4_name,
                };
                index.insert((parsed.start_ms, name_str.to_owned()), entry);
            } else if let Some((ms, legacy_boot, seq)) = parse_legacy_disk_segment(name_str) {
                // Account legacy unhashed files for eviction/quota without exposing them over HTTP.
                total_bytes = total_bytes.checked_add(len).context("storage overflow")?;
                if legacy_boot != boot {
                    prior_boot += 1;
                }
                let entry = CatalogEntry {
                    id: name_str.to_owned(),
                    lane: lane.clone(),
                    boot_id: legacy_boot,
                    start_ms: ms,
                    end_ms: ms.saturating_add(default_cadence_ms),
                    part: 0,
                    expected_parts: 1,
                    revision: 0,
                    seq,
                    sha256: String::new(),
                    bytes: len,
                    row_count: 0,
                    seal_ms: ms,
                    metadata_epoch: 0,
                    quality: QualityStatus::Unknown,
                    has_off_tick_prices: false,
                    is_v4_name: false,
                };
                index.insert((ms, name_str.to_owned()), entry);
            } else {
                unmanaged_bytes = unmanaged_bytes.checked_add(len).context("storage overflow")?;
            }
        }
        sync_dir(&root)?;
        stats.bytes = total_bytes;
        stats.unmanaged_bytes = unmanaged_bytes;
        stats.retained_segments = index.len() as u64;
        stats.prior_boot_segments = prior_boot;
        stats.oldest_minute_ms = index.keys().next().map(|(m, _)| *m);
        stats.newest_minute_ms = index.keys().last().map(|(m, _)| *m);
        stats.free_bytes = fs2::available_space(&root)?;
        Ok(Self {
            root,
            lane,
            default_cadence_ms,
            _lock: lock,
            boot,
            cap,
            free_floor,
            max_age,
            index,
            stats,
        })
    }

    pub fn snapshot_entries(&self) -> Vec<CatalogEntry> {
        // Never expose legacy unhashed entries through the HTTP catalog API.
        self.index
            .values()
            .filter(|e| !e.sha256.is_empty())
            .cloned()
            .collect()
    }

    pub fn available_boots(&self) -> HashSet<String> {
        self.index
            .values()
            .filter(|e| !e.sha256.is_empty())
            .map(|e| e.boot_id.clone())
            .collect()
    }

    pub fn rescan_unmanaged(&mut self) -> Result<()> {
        let mut unmanaged = 0u64;
        let mut managed_missing = Vec::new();
        let mut disk_ids = HashSet::new();
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            ensure!(e.file_type()?.is_file(), "unexpected non-regular journal entry");
            let name = e.file_name();
            let len = e.metadata()?.len();
            if let Some(s) = name.to_str() {
                if segment_time(s).is_some() {
                    disk_ids.insert(s.to_owned());
                    continue;
                }
            }
            unmanaged = unmanaged.checked_add(len).context("storage overflow")?;
        }
        for (k, v) in &self.index {
            if !disk_ids.contains(&v.id) {
                managed_missing.push(k.clone());
            }
        }
        for k in managed_missing {
            if let Some(removed) = self.index.remove(&k) {
                self.stats.bytes = self.stats.bytes.saturating_sub(removed.bytes);
                if removed.boot_id != self.boot {
                    self.stats.prior_boot_segments = self.stats.prior_boot_segments.saturating_sub(1);
                }
            }
        }
        self.stats.unmanaged_bytes = unmanaged;
        self.stats.retained_segments = self.index.len() as u64;
        Ok(())
    }

    pub fn trim(&mut self, stamp: u64, incoming: u64) -> Result<()> {
        ensure!(incoming <= self.cap, "reservation exceeds storage ceiling");
        self.rescan_unmanaged()?;
        let mut total = self.stats.bytes;
        let unmanaged = self.stats.unmanaged_bytes;
        let mut free = fs2::available_space(&self.root)?;
        ensure!(
            unmanaged.saturating_add(incoming) <= self.cap,
            "unmanaged files leave insufficient journal headroom"
        );
        let mut to_remove = Vec::new();
        for (key @ (ms, _), entry) in &self.index {
            let age = *ms < stamp.saturating_sub(self.max_age);
            let capacity = total.saturating_add(unmanaged).saturating_add(incoming) > self.cap;
            let space = free < self.free_floor.saturating_add(incoming);
            if !age && !capacity && !space {
                break;
            }
            let reason = if age {
                "age"
            } else if capacity {
                "capacity"
            } else {
                "free_space"
            };
            let path = self.root.join(&entry.id);
            if path.exists() {
                fs::remove_file(&path)?;
            }
            total = total.saturating_sub(entry.bytes);
            self.stats.evicted += 1;
            self.stats.bytes_evicted += entry.bytes;
            self.stats.oldest_evicted_through_ms = Some(
                self.stats
                    .oldest_evicted_through_ms
                    .map_or(entry.end_ms, |m| m.max(entry.end_ms)),
            );
            self.stats.last_eviction_reason = Some(reason.into());
            match reason {
                "age" => self.stats.age_evictions += 1,
                "capacity" => self.stats.capacity_evictions += 1,
                _ => self.stats.free_space_evictions += 1,
            }
            if entry.boot_id != self.boot {
                self.stats.prior_boot_segments = self.stats.prior_boot_segments.saturating_sub(1);
            }
            to_remove.push(key.clone());
            if space {
                free = fs2::available_space(&self.root)?;
            }
        }
        let removed = to_remove.len();
        for k in to_remove {
            self.index.remove(&k);
        }
        if removed > 0 {
            sync_dir(&self.root)?;
            self.stats.catalog_generation += 1;
        }
        self.stats.bytes = total;
        self.stats.retained_segments = self.index.len() as u64;
        self.stats.oldest_minute_ms = self.index.keys().next().map(|(m, _)| *m);
        self.stats.newest_minute_ms = self.index.keys().last().map(|(m, _)| *m);
        self.stats.free_bytes = fs2::available_space(&self.root)?;
        ensure!(
            total.saturating_add(unmanaged).saturating_add(incoming) <= self.cap
                && self.stats.free_bytes >= self.free_floor.saturating_add(incoming),
            "storage headroom unavailable"
        );
        Ok(())
    }

    #[cfg(test)]
    pub fn write(&mut self, minute: u64, rows: &[Row], stamp: u64) -> Result<()> {
        let levels = rows.iter().map(|r| r.levels.len()).sum::<usize>();
        self.write_records(minute, rows, levels, stamp)?;
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn write_records<T: Serialize>(
        &mut self,
        minute: u64,
        rows: &[T],
        levels: usize,
        stamp: u64,
    ) -> Result<CatalogEntry> {
        let meta = CommitMeta {
            end_ms: minute.saturating_add(self.default_cadence_ms),
            part: 0,
            expected_parts: 1,
            revision: 0,
            row_count: rows.len() as u32,
            metadata_epoch: 0,
            quality: QualityStatus::ObservedContiguous,
            has_off_tick_prices: false,
            use_v4_name: false,
        };
        self.write_records_with_meta(minute, rows, levels, stamp, meta)
    }

    pub fn write_records_with_meta<T: Serialize>(
        &mut self,
        minute: u64,
        rows: &[T],
        levels: usize,
        stamp: u64,
        meta: CommitMeta,
    ) -> Result<CatalogEntry> {
        let begin = Instant::now();
        let estimate = 65_536u64
            .checked_add((rows.len() as u64).checked_mul(2048).context("row estimate")?)
            .and_then(|n| n.checked_add((levels as u64).checked_mul(192)?))
            .context("segment reservation overflow")?;
        let reserve = MAX_SEGMENT_COMPRESSED_BYTES.min(self.cap).min(estimate);
        let seq = self.stats.written + 1;
        let legacy_path = self.root.join(format!(
            "minute-{minute:013}-{}-{seq:06}.jsonl.gz",
            self.boot
        ));
        let temp_name = if meta.use_v4_name {
            format!(
                "seg-{minute:013}-{:013}-{}-p{:02}r{:02}-{seq:06}.jsonl.tmp",
                meta.end_ms, self.boot, meta.part, meta.revision
            )
        } else {
            format!("minute-{minute:013}-{}-{seq:06}.jsonl.tmp", self.boot)
        };
        let temp = self.root.join(temp_name);
        ensure!(!legacy_path.exists() && !temp.exists(), "segment conflict");
        self.trim(stamp, reserve)?;

        let result = (|| -> Result<CatalogEntry> {
            let f = OpenOptions::new().write(true).create_new(true).open(&temp)?;
            let mut out = BufWriter::with_capacity(
                65_536,
                GzEncoder::new(
                    HashingBoundedFile {
                        file: f,
                        remaining: reserve,
                        hasher: Sha256::new(),
                        written: 0,
                    },
                    Compression::fast(),
                ),
            );
            for row in rows {
                serde_json::to_writer(&mut out, row)?;
                out.write_all(b"\n")?;
            }
            let encoder = out.into_inner().map_err(|e| e.into_error())?;
            let mut hf = encoder.finish().map_err(|e| {
                if e.kind() == io::ErrorKind::FileTooLarge {
                    anyhow::Error::new(SegmentTooLarge { reserve_bytes: reserve })
                } else {
                    anyhow::Error::new(e)
                }
            })?;
            hf.flush()?;
            let fsync_begin = Instant::now();
            hf.file.sync_all()?;
            let fsync_ms = fsync_begin.elapsed().as_millis() as u64;
            let size = hf.written;
            let digest = format!("{:x}", hf.hasher.finalize());
            drop(hf.file);
            ensure!(size <= reserve, "segment exceeded bounded reservation");
            ensure!(
                fs2::available_space(&self.root)? >= self.free_floor,
                "storage free floor crossed"
            );
            ensure!(!legacy_path.exists(), "segment conflict");
            let id = if meta.use_v4_name {
                format_v4_segment_id(
                    minute,
                    meta.end_ms,
                    &self.boot,
                    meta.part,
                    meta.revision,
                    seq,
                    &digest,
                )
            } else {
                format_v3_segment_id(minute, &self.boot, seq, &digest)
            };
            let committed = self.root.join(&id);
            ensure!(!committed.exists(), "segment digest conflict");
            fs::rename(&temp, &committed)?;
            sync_dir(&self.root)?;

            let entry = CatalogEntry {
                id: id.clone(),
                lane: self.lane.clone(),
                boot_id: self.boot.clone(),
                start_ms: minute,
                end_ms: meta.end_ms,
                part: meta.part,
                expected_parts: meta.expected_parts,
                revision: meta.revision,
                seq,
                sha256: digest,
                bytes: size,
                row_count: meta.row_count,
                seal_ms: stamp,
                metadata_epoch: meta.metadata_epoch,
                quality: meta.quality,
                has_off_tick_prices: meta.has_off_tick_prices,
                is_v4_name: meta.use_v4_name,
            };
            self.index.insert((minute, id), entry.clone());
            self.stats.written = seq;
            self.stats.bytes += size;
            self.stats.retained_segments = self.index.len() as u64;
            self.stats.oldest_minute_ms = self.index.keys().next().map(|(m, _)| *m);
            self.stats.newest_minute_ms = self.index.keys().last().map(|(m, _)| *m);
            self.stats.free_bytes = fs2::available_space(&self.root)?;
            self.stats.peak_segment_bytes = self.stats.peak_segment_bytes.max(size);
            self.stats.max_write_ms = self
                .stats
                .max_write_ms
                .max(begin.elapsed().as_millis() as u64);
            self.stats.max_fsync_ms = self.stats.max_fsync_ms.max(fsync_ms);
            self.stats.catalog_generation += 1;
            Ok(entry)
        })();

        if result.is_err() && temp.exists() {
            let _ = fs::remove_file(&temp);
        }
        result
    }

    #[allow(dead_code)]
    pub fn entry_by_id(&self, id: &str) -> Option<&CatalogEntry> {
        let parsed = parse_segment_id(id)?;
        self.index.get(&(parsed.start_ms, id.to_owned()))
    }

    /// Unused helper retained for Arc-based snapshots if needed later.
    #[allow(dead_code)]
    pub fn snapshot_arc(&self) -> Arc<Vec<CatalogEntry>> {
        Arc::new(self.snapshot_entries())
    }
}

#[cfg(unix)]
fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}
#[cfg(not(unix))]
fn sync_dir(_: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use jackal_collector::{Accumulator, Spec, Trade};
    use std::io::{BufRead, BufReader};

    #[test]
    fn journal_roundtrip_and_eviction() {
        let root = std::env::temp_dir().join(format!("jackal-rust-journal-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let mut j = Journal::new(
            root.clone(),
            "12345678901234567890123456789012".into(),
            MIB,
            0,
            80_000,
        )
        .unwrap();
        let m = 1_700_000_040_000 / 60_000 * 60_000;
        let mut a = Accumulator::new(
            vec![Spec {
                symbol: "BTCUSDT".into(),
                price_scale: 2,
                qty_scale: 3,
                tick_units: 1,
                order_tick_units: None,
                metadata_epoch: 0,
            }],
            100,
            100,
        )
        .unwrap();
        a.connected(m - 1);
        let t = Trade {
            kind: "aggTrade",
            symbol: "BTCUSDT".into(),
            id: 1,
            ts: m + 1,
            price: "100.00",
            qty: "0.125",
            buyer_maker: false,
            market: Some(1),
        };
        a.trade(&t, m + 2).unwrap();
        let groups = a.seal(m + 65_000, false);
        j.write(m, &groups[&m], m + 65_000).unwrap();
        let f = fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "gz"))
            .unwrap();
        let decoded: Row = serde_json::from_str(
            &BufReader::new(GzDecoder::new(File::open(&f).unwrap()))
                .lines()
                .next()
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(decoded, groups[&m][0]);
        assert!(j.stats.bytes > 0);
        // Verify streaming SHA-256 matches actual file bytes on disk!
        let disk_bytes = fs::read(&f).unwrap();
        let disk_sha = collector_proto::sha256_hex(&disk_bytes);
        assert!(f.file_name().unwrap().to_str().unwrap().contains(&disk_sha));

        let mut t = t;
        t.id = 2;
        t.ts = m + 60_001;
        a.trade(&t, m + 65_001).unwrap();
        let g = a.seal(m + 125_000, false);
        j.write(m + 60_000, &g[&(m + 60_000)], m + 125_000).unwrap();
        assert!(!f.exists());
        assert_eq!(j.stats.evicted, 1);
        assert_eq!(j.stats.oldest_evicted_through_ms, Some(m + 60_000));
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn prior_boot_discovery_on_restart() {
        let root =
            std::env::temp_dir().join(format!("jackal-rust-prior-boot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let b1 = "1".repeat(32);
        let b2 = "2".repeat(32);
        let m = 1_800_000_000_000u64;
        let mut j1 = Journal::new(root.clone(), b1.clone(), 4 * MIB, 0, 86_400_000).unwrap();
        j1.write(m, &[fixture_row(0, m, 1)], m + 65_000).unwrap();
        drop(j1);
        let j2 = Journal::new(root.clone(), b2.clone(), 4 * MIB, 0, 86_400_000).unwrap();
        assert_eq!(j2.stats.retained_segments, 1);
        assert_eq!(j2.stats.prior_boot_segments, 1);
        assert!(j2.available_boots().contains(&b1));
        drop(j2);
        fs::remove_dir_all(root).unwrap();
    }

    fn root_for(name: &str) -> PathBuf {
        let root =
            std::env::temp_dir().join(format!("jackal-journal-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }
    fn fixture_row(i: usize, m: u64, seed: u64) -> Row {
        let levels: Vec<_> = (0..12)
            .map(|j| {
                let x = seed.wrapping_mul(6364136223846793005).rotate_left((j * 5) as u32)
                    ^ ((i as u64 + 17).wrapping_mul(1442695040888963407));
                (10000 + j, (x as u128) + 1, (x.rotate_left(17) as u128) + 1, 2)
            })
            .collect();
        Row {
            symbol: format!("S{i}USDT"),
            minute_ms: m,
            price_scale: 2,
            qty_scale: 16,
            tick_units: 1,
            open: 10000,
            high: 10011,
            low: 10000,
            close: 10011,
            open_ms: m + 1,
            close_ms: m + 59999,
            buy: levels.iter().map(|l| l.1).sum(),
            sell: levels.iter().map(|l| l.2).sum(),
            quote: levels.iter().map(|l| l.0 as u128 * (l.1 + l.2)).sum(),
            count: 24,
            first_id: seed,
            last_id: seed + 23,
            quality: "observed_contiguous".into(),
            levels,
            order_tick_units: None,
            off_order_tick_count: 0,
            metadata_epoch: 0,
            first_recv_ms: None,
            last_recv_ms: None,
            verified_zero_activity: false,
        }
    }

    #[test]
    fn stress_24h_shard_with_rotation_and_decode() {
        let root = root_for("stress");
        let cap = 8 * MIB;
        let mut j = Journal::new(root.clone(), "a".repeat(32), cap, 0, 86_400_000).unwrap();
        let start = 1_800_000_000_000;
        let timer = Instant::now();
        let mut peak = 0;
        let mut produced = 0;
        for k in 0..1440u64 {
            let m = start + k * 60_000;
            let rows: Vec<_> = (0..260)
                .map(|i| fixture_row(i, m, k * 1000 + i as u64 * 37))
                .collect();
            j.write(m, &rows, m + 65_000).unwrap();
            let actual: u64 = fs::read_dir(&root)
                .unwrap()
                .map(|e| {
                    let e = e.unwrap();
                    assert!(!e.file_name().to_string_lossy().ends_with(".tmp"));
                    e.metadata().unwrap().len()
                })
                .sum();
            assert_eq!(actual, j.stats.bytes + j.stats.unmanaged_bytes);
            assert!(actual <= cap);
            peak = peak.max(actual);
            produced = j.stats.bytes + j.stats.bytes_evicted;
        }
        assert!(j.stats.capacity_evictions > 0);
        assert_eq!(j.stats.written, 1440);
        assert_eq!(j.stats.newest_minute_ms, Some(start + 1439 * 60_000));
        let mut decoded_count = 0;
        for e in fs::read_dir(&root).unwrap() {
            let e = e.unwrap();
            if e.path().extension().is_some_and(|x| x == "gz") {
                let mut rows = 0;
                for line in BufReader::new(GzDecoder::new(File::open(e.path()).unwrap())).lines() {
                    let row: Row = serde_json::from_str(&line.unwrap()).unwrap();
                    assert_eq!(row.buy, row.levels.iter().map(|l| l.1).sum::<u128>());
                    assert_eq!(row.sell, row.levels.iter().map(|l| l.2).sum::<u128>());
                    assert_eq!(
                        row.quote,
                        row.levels.iter().map(|l| l.0 as u128 * (l.1 + l.2)).sum::<u128>()
                    );
                    rows += 1;
                }
                assert_eq!(rows, 260);
                decoded_count += rows;
            }
        }
        assert_eq!(decoded_count, j.stats.retained_segments * 260);
        println!(
            "STORAGE_STRESS minutes=1440 rows=374400 levels=4492800 produced_bytes={produced} peak_bytes={peak} retained_segments={} evicted={} decoded_rows={decoded_count} max_write_ms={} elapsed_ms={}",
            j.stats.retained_segments,
            j.stats.evicted,
            j.stats.max_write_ms,
            timer.elapsed().as_millis()
        );
        j.trim(start + 2 * 86_400_000, 0).unwrap();
        assert_eq!(j.stats.bytes, 0);
        assert!(j.stats.age_evictions > 0);
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn journal_crash_cleanup_lock_conflict_and_real_cap_accounting() {
        let root = root_for("crash");
        fs::create_dir_all(&root).unwrap();
        let boot = "b".repeat(32);
        let m = 1_800_000_000_000;
        let orphan = root.join(format!("minute-{m}-{boot}-000001.jsonl.tmp"));
        fs::write(&orphan, b"partial gzip").unwrap();
        let other = root.join("unrelated.txt");
        fs::write(&other, b"keep").unwrap();
        let j = Journal::new(root.clone(), boot.clone(), 600 * MIB, 0, 86_400_000).unwrap();
        assert!(!orphan.exists());
        assert_eq!(j.stats.orphan_temps_removed, 1);
        assert!(Journal::new(root.clone(), "c".repeat(32), MIB, 0, 100).is_err());
        let old = root.join(format!("minute-{m}-{}-000001.jsonl.gz", "d".repeat(32)));
        File::create(&old).unwrap().set_len(600 * MIB - 1024).unwrap();
        // Rebuild index to observe externally created sparse file.
        drop(j);
        let mut j = Journal::new(root.clone(), boot.clone(), 600 * MIB, 0, 86_400_000).unwrap();
        j.write(m + 60_000, &[fixture_row(0, m + 60_000, 1)], m + 125_000)
            .unwrap();
        assert!(!old.exists());
        assert_eq!(j.stats.capacity_evictions, 1);
        assert_eq!(fs::read(&other).unwrap(), b"keep");
        let conflict = root.join(format!("minute-{}-{boot}-000002.jsonl.gz", m + 120_000));
        fs::write(&conflict, b"existing").unwrap();
        assert!(j.write(m + 120_000, &[], m + 185_000).is_err());
        assert_eq!(fs::read(conflict).unwrap(), b"existing");
        drop(j);
        let mut j = Journal::new(root.clone(), "c".repeat(32), 600 * MIB, u64::MAX, 86_400_000).unwrap();
        assert!(j.trim(m + 185_000, 1).is_err());
        assert_eq!(fs::read(other).unwrap(), b"keep");
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bounded_writer_and_failed_segment_cleanup() {
        let root = root_for("bounded");
        let mut j = Journal::new(root.clone(), "e".repeat(32), 128, 0, 80_000).unwrap();
        let m = 1_800_000_000_000;
        assert!(j.write(m, &[fixture_row(1, m, 9)], m + 65_000).is_err());
        assert_eq!(j.stats.written, 0);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
        let file = File::create(root.join("direct")).unwrap();
        let mut bounded = HashingBoundedFile {
            file,
            remaining: 5,
            hasher: Sha256::new(),
            written: 0,
        };
        bounded.write_all(b"12345").unwrap();
        assert!(bounded.write_all(b"6").is_err());
        assert_eq!(bounded.file.metadata().unwrap().len(), 5);
        drop(bounded);
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[ignore = "heavy offline 600 MiB physical storage qualification"]
    fn physical_production_cap_dense_stress() {
        let root = root_for("physical");
        let cap = 600 * MIB;
        let mut j = Journal::new(root.clone(), "f".repeat(32), cap, 150 * MIB, 86_400_000).unwrap();
        let start = 1_800_000_000_000;
        let timer = Instant::now();
        let mut rng = 123456789u64;
        let mut random = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut peak = 0;
        let mut processed = 0;
        for k in 0..400u64 {
            let m = start + k * 60_000;
            let rows: Vec<_> = (0..260)
                .map(|i| {
                    let mut r = fixture_row(i, m, k * 1000 + i as u64 * 37);
                    r.levels = (0..384)
                        .map(|j| (10000 + j, random() as u128 + 1, random() as u128 + 1, 2))
                        .collect();
                    r.high = 10383;
                    r.close = 10383;
                    r.count = 768;
                    r.last_id = r.first_id + 767;
                    r.buy = r.levels.iter().map(|l| l.1).sum();
                    r.sell = r.levels.iter().map(|l| l.2).sum();
                    r.quote = r.levels.iter().map(|l| l.0 as u128 * (l.1 + l.2)).sum();
                    r
                })
                .collect();
            j.write(m, &rows, m + 65_000).unwrap();
            let actual: u64 = fs::read_dir(&root)
                .unwrap()
                .map(|e| {
                    let e = e.unwrap();
                    assert!(!e.file_name().to_string_lossy().ends_with(".tmp"));
                    e.metadata().unwrap().len()
                })
                .sum();
            assert_eq!(actual, j.stats.bytes + j.stats.unmanaged_bytes);
            assert!(actual <= cap);
            peak = peak.max(actual);
            processed += 99840;
            if j.stats.capacity_evictions >= 5 {
                break;
            }
        }
        assert!(j.stats.capacity_evictions >= 5, "no actual cap pressure");
        let newest = fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "gz"))
            .max()
            .unwrap();
        let mut n = 0;
        for line in BufReader::new(GzDecoder::new(File::open(newest).unwrap())).lines() {
            let r: Row = serde_json::from_str(&line.unwrap()).unwrap();
            assert_eq!(r.levels.len(), 384);
            jackal_collector::summarize(&[r.clone()], r.minute_ms, r.minute_ms + 60_000).unwrap();
            n += 1;
        }
        assert_eq!(n, 260);
        println!(
            "PHYSICAL_STRESS segments={} levels={processed} produced_bytes={} peak_bytes={peak} retained={} evicted={} max_write_ms={} max_fsync_ms={} elapsed_ms={}",
            j.stats.written,
            j.stats.bytes + j.stats.bytes_evicted,
            j.stats.retained_segments,
            j.stats.evicted,
            j.stats.max_write_ms,
            j.stats.max_fsync_ms,
            timer.elapsed().as_millis()
        );
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }
}
