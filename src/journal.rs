use anyhow::{ensure, Context, Result};
use flate2::{write::GzEncoder, Compression};
use jackal_collector::Row;
use serde::Serialize;
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::Instant,
};
pub const MIB: u64 = 1024 * 1024;

#[derive(Default, Serialize)]
pub struct Stats {
    pub bytes: u64,
    pub written: u64,
    pub evicted: u64,
    pub bytes_evicted: u64,
    pub peak_segment_bytes: u64,
    pub max_write_ms: u64,
}
pub struct Journal {
    root: PathBuf,
    boot: String,
    cap: u64,
    free_floor: u64,
    max_age: u64,
    pub stats: Stats,
    pub sample: Vec<serde_json::Value>,
}
fn segment_time(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("minute-")?.strip_suffix(".jsonl.gz")?;
    let mut parts = rest.split('-');
    let time = parts.next()?;
    let boot = parts.next()?;
    let counter = parts.next()?;
    if parts.next().is_some()
        || time.len() != 13
        || boot.len() != 32
        || counter.len() != 6
        || !boot.bytes().all(|b| b.is_ascii_hexdigit())
        || !counter.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    time.parse().ok()
}
impl Journal {
    pub fn new(
        root: PathBuf,
        boot: String,
        cap: u64,
        free_floor: u64,
        max_age: u64,
    ) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            boot,
            cap,
            free_floor,
            max_age,
            stats: Stats::default(),
            sample: Vec::new(),
        })
    }
    fn trim(&mut self, stamp: u64, incoming: u64) -> Result<()> {
        let mut files = Vec::new();
        let mut total = 0u64;
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            let ty = e.file_type()?;
            if !ty.is_file() {
                continue;
            }
            let name = e.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if let Some(ms) = segment_time(name) {
                let n = e.metadata()?.len();
                total = total.checked_add(n).context("storage overflow")?;
                files.push((ms, e.path(), n));
            }
        }
        files.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        for (ms, path, n) in files {
            if ms < stamp.saturating_sub(self.max_age)
                || total.saturating_add(incoming) > self.cap
                || fs2::available_space(&self.root)? < self.free_floor.saturating_add(incoming)
            {
                fs::remove_file(&path)?;
                total -= n;
                self.stats.evicted += 1;
                self.stats.bytes_evicted += n;
            }
        }
        self.stats.bytes = total;
        ensure!(
            total.saturating_add(incoming) <= self.cap
                && fs2::available_space(&self.root)? >= self.free_floor.saturating_add(incoming),
            "storage headroom unavailable"
        );
        Ok(())
    }
    pub fn write(&mut self, minute: u64, rows: &[Row], stamp: u64) -> Result<()> {
        let begin = Instant::now();
        let reserve = (16 * MIB).min(self.cap);
        self.trim(stamp, reserve)?;
        let seq = self.stats.written + 1;
        let final_path = self.root.join(format!(
            "minute-{minute:013}-{}-{seq:06}.jsonl.gz",
            self.boot
        ));
        let temp = final_path.with_extension("tmp");
        let result = (|| {
            let f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)?;
            let mut out = BufWriter::with_capacity(
                65536,
                GzEncoder::new(BufWriter::with_capacity(65536, f), Compression::fast()),
            );
            for row in rows {
                serde_json::to_writer(&mut out, row)?;
                out.write_all(b"\n")?;
            }
            let encoder = out.into_inner().map_err(|e| e.into_error())?;
            let mut f = encoder.finish()?;
            f.flush()?;
            f.get_ref().sync_all()?;
            let size = fs::metadata(&temp)?.len();
            ensure!(size <= reserve, "segment exceeded bounded reservation");
            self.trim(stamp, size)?;
            ensure!(!final_path.exists(), "segment conflict");
            fs::rename(&temp, &final_path)?;
            sync_dir(&self.root)?;
            self.stats.written = seq;
            self.stats.bytes += size;
            self.stats.peak_segment_bytes = self.stats.peak_segment_bytes.max(size);
            self.stats.max_write_ms = self
                .stats
                .max_write_ms
                .max(begin.elapsed().as_millis() as u64);
            let mut sorted: Vec<_> = rows.iter().collect();
            sorted.sort_by_key(|r| {
                (
                    !matches!(r.symbol.as_str(), "BTCUSDT" | "ETHUSDT"),
                    std::cmp::Reverse(r.count),
                    r.symbol.as_str(),
                )
            });
            self.sample=sorted.into_iter().take(8).map(|r|serde_json::json!({
                "symbol":r.symbol,"minute_ms":r.minute_ms,"price_scale":r.price_scale,"qty_scale":r.qty_scale,
                "buy":r.buy,"sell":r.sell,"quote":r.quote,"count":r.count,"quality":r.quality
            })).collect();
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result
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
        let f = fs::read_dir(&root).unwrap().next().unwrap().unwrap().path();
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
        let mut t = t;
        t.id = 2;
        t.ts = m + 60_001;
        a.trade(&t, m + 65_001).unwrap();
        let g = a.seal(m + 125_000, false);
        j.write(m + 60_000, &g[&(m + 60_000)], m + 125_000).unwrap();
        assert!(!f.exists());
        assert_eq!(j.stats.evicted, 1);
        fs::remove_dir_all(root).unwrap();
    }
}
