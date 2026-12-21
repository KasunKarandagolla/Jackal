use anyhow::{ensure, Context, Result};
use flate2::{write::GzEncoder, Compression};
#[cfg(test)]
use jackal_collector::Row;
use serde::Serialize;
use sha2::{Digest,Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};
pub const MIB: u64 = 1024 * 1024;

#[derive(Default, Serialize)]
pub struct Stats {
    pub bytes: u64,
    pub retained_segments: u64,
    pub oldest_minute_ms: Option<u64>,
    pub newest_minute_ms: Option<u64>,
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
}
pub struct Journal {
    root: PathBuf,
    _lock: File,
    boot: String,
    cap: u64,
    free_floor: u64,
    max_age: u64,
    pub stats: Stats,
}
fn segment_time(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("minute-")?.strip_suffix(".jsonl.gz")?;
    let mut parts = rest.split('-');
    let time = parts.next()?;
    let boot = parts.next()?;
    let counter = parts.next()?;
    let hash = parts.next();
    if parts.next().is_some() || hash.is_some_and(|h| h.len()!=64 || !h.bytes().all(|b|b.is_ascii_hexdigit()))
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
// Bound compressed bytes before the actual file write, including gzip trailer.
struct BoundedFile {
    file: File,
    remaining: u64,
}
impl Write for BoundedFile {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() as u64 > self.remaining {
            return Err(io::Error::other("compressed segment reservation exceeded"));
        }
        let n = self.file.write(data)?;
        self.remaining -= n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> { self.file.flush() }
}
impl Journal {
    pub fn new(
        root: PathBuf,
        boot: String,
        cap: u64,
        free_floor: u64,
        max_age: u64,
    ) -> Result<Self> {
        ensure!(cap > 0 && max_age > 0, "invalid journal limits");
        ensure!(boot.len() == 32 && boot.bytes().all(|b| b.is_ascii_hexdigit()), "invalid boot");
        fs::create_dir_all(&root)?;
        ensure!(!fs::symlink_metadata(&root)?.file_type().is_symlink(), "journal root symlink");
        let lock_path = root.join(".journal.lock");
        if let Ok(meta) = fs::symlink_metadata(&lock_path) {
            ensure!(meta.file_type().is_file(), "invalid journal lock");
        }
        let lock = OpenOptions::new().create(true).truncate(false).read(true).write(true).open(lock_path)?;
        fs2::FileExt::try_lock_exclusive(&lock).context("journal already owned")?;
        let mut stats = Stats::default();
        for e in fs::read_dir(&root)? {
            let e = e?;
            let name = e.file_name();
            if let Some(base) = name.to_str().and_then(|s| s.strip_suffix(".tmp")) {
                if e.file_type()?.is_file() && segment_time(&format!("{base}.gz")).is_some() {
                    fs::remove_file(e.path())?;
                    stats.orphan_temps_removed += 1;
                }
            }
        }
        sync_dir(&root)?;
        Ok(Self {
            root,
            _lock: lock,
            boot,
            cap,
            free_floor,
            max_age,
            stats,
        })
    }
    pub fn trim(&mut self, stamp: u64, incoming: u64) -> Result<()> {
        ensure!(incoming <= self.cap, "reservation exceeds storage ceiling");
        let mut files = Vec::new();
        let mut total = 0u64;
        let mut unmanaged = 0u64;
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            ensure!(e.file_type()?.is_file(), "unexpected non-regular journal entry");
            let name = e.file_name();
            let n = e.metadata()?.len();
            if let Some(ms) = name.to_str().and_then(segment_time) {
                total = total.checked_add(n).context("storage overflow")?;
                files.push((ms, e.path(), n));
            } else {
                unmanaged = unmanaged.checked_add(n).context("storage overflow")?;
            }
        }
        files.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        let mut free = fs2::available_space(&self.root)?;
        ensure!(unmanaged.saturating_add(incoming) <= self.cap,
            "unmanaged files leave insufficient journal headroom");
        let mut removed = 0;
        for (ms, path, n) in &files {
            let age = *ms < stamp.saturating_sub(self.max_age);
            let capacity = total.saturating_add(unmanaged).saturating_add(incoming) > self.cap;
            let space = free < self.free_floor.saturating_add(incoming);
            if !age && !capacity && !space { break; }
            fs::remove_file(path)?;
            total -= n;
            removed += 1;
            self.stats.evicted += 1;
            self.stats.bytes_evicted += n;
            if age { self.stats.age_evictions += 1; }
            else if capacity { self.stats.capacity_evictions += 1; }
            else { self.stats.free_space_evictions += 1; }
            if space { free = fs2::available_space(&self.root)?; }
        }
        if removed > 0 { sync_dir(&self.root)?; }
        self.stats.bytes = total;
        self.stats.unmanaged_bytes = unmanaged;
        self.stats.retained_segments = (files.len() - removed) as u64;
        self.stats.oldest_minute_ms = files.get(removed).map(|x| x.0);
        self.stats.newest_minute_ms = files.get(removed..).and_then(|f| f.last()).map(|x| x.0);
        self.stats.free_bytes = fs2::available_space(&self.root)?;
        ensure!(total.saturating_add(unmanaged).saturating_add(incoming) <= self.cap
            && self.stats.free_bytes >= self.free_floor.saturating_add(incoming),
            "storage headroom unavailable");
        Ok(())
    }
    #[cfg(test)]
    pub fn write(&mut self, minute: u64, rows: &[Row], stamp: u64) -> Result<()> {
        let levels=rows.iter().map(|r| r.levels.len()).sum::<usize>();
        self.write_records(minute,rows,levels,stamp)?;
        Ok(())
    }
    pub fn write_records<T:Serialize>(&mut self, minute:u64, rows:&[T], levels:usize, stamp:u64)->Result<()> {
        let begin=Instant::now();
        // Reserve a conservative upper estimate for JSON plus codec overhead;
        // the bounded writer enforces the chosen reservation even if estimate is wrong.
        let estimate = 65536u64.checked_add((rows.len() as u64).checked_mul(2048).context("row estimate")?)
            .and_then(|n|n.checked_add((levels as u64).checked_mul(192)?)).context("segment reservation overflow")?;
        let reserve = (16 * MIB).min(self.cap).min(estimate);
        let seq = self.stats.written + 1;
        let final_path = self.root.join(format!(
            "minute-{minute:013}-{}-{seq:06}.jsonl.gz",
            self.boot
        ));
        let temp = final_path.with_extension("tmp");
        ensure!(!final_path.exists() && !temp.exists(), "segment conflict");
        self.trim(stamp, reserve)?;
        let result = (|| {
            let f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)?;
            let mut out = BufWriter::with_capacity(
                65536,
                GzEncoder::new(BoundedFile { file: f, remaining: reserve }, Compression::fast()),
            );
            for row in rows {
                serde_json::to_writer(&mut out, row)?;
                out.write_all(b"\n")?;
            }
            let encoder = out.into_inner().map_err(|e| e.into_error())?;
            let mut f = encoder.finish()?;
            f.flush()?;
            f.file.sync_all()?;
            let size = fs::metadata(&temp)?.len();
            ensure!(size <= reserve, "segment exceeded bounded reservation");
            ensure!(fs2::available_space(&self.root)? >= self.free_floor, "storage free floor crossed");
            ensure!(!final_path.exists(), "segment conflict");
            let mut hash=Sha256::new();
            let mut input=File::open(&temp)?;
            let mut buf=[0u8;65536];
            loop { let n=input.read(&mut buf)?; if n==0 {break;} hash.update(&buf[..n]); }
            drop(input);
            let digest=format!("{:x}",hash.finalize());
            let committed=self.root.join(format!("minute-{minute:013}-{}-{seq:06}-{digest}.jsonl.gz",self.boot));
            ensure!(!committed.exists(),"segment digest conflict");
            fs::rename(&temp, &committed)?;
            sync_dir(&self.root)?;
            self.stats.written = seq;
            self.stats.bytes += size;
            self.stats.retained_segments += 1;
            self.stats.oldest_minute_ms = Some(self.stats.oldest_minute_ms.map_or(minute, |m| m.min(minute)));
            self.stats.newest_minute_ms = Some(self.stats.newest_minute_ms.map_or(minute, |m| m.max(minute)));
            self.stats.free_bytes = fs2::available_space(&self.root)?;
            self.stats.peak_segment_bytes = self.stats.peak_segment_bytes.max(size);
            self.stats.max_write_ms = self
                .stats
                .max_write_ms
                .max(begin.elapsed().as_millis() as u64);
            Ok(())
        })();
        if result.is_err() && temp.exists() {
            fs::remove_file(&temp).context("failed segment cleanup")?;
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
        let f = fs::read_dir(&root).unwrap().map(|e|e.unwrap().path()).find(|p|p.extension().is_some_and(|x|x=="gz")).unwrap();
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
        drop(j);
        fs::remove_dir_all(root).unwrap();
    }
    fn root_for(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("jackal-journal-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }
    fn fixture_row(i: usize, m: u64, seed: u64) -> Row {
        let levels: Vec<_> = (0..12).map(|j| {
            let x = seed.wrapping_mul(6364136223846793005).rotate_left((j*5) as u32)
                ^ ((i as u64 + 17).wrapping_mul(1442695040888963407));
            (10000+j, (x as u128)+1, (x.rotate_left(17) as u128)+1, 2)
        }).collect();
        Row {symbol:format!("S{i}USDT"),minute_ms:m,price_scale:2,qty_scale:16,tick_units:1,
             open:10000,high:10011,low:10000,close:10011,open_ms:m+1,close_ms:m+59999,
             buy:levels.iter().map(|l|l.1).sum(),sell:levels.iter().map(|l|l.2).sum(),
             quote:levels.iter().map(|l|l.0 as u128*(l.1+l.2)).sum(),count:24,
             first_id:seed,last_id:seed+23,quality:"observed_contiguous".into(),levels}
    }
    #[test]
    fn stress_24h_shard_with_rotation_and_decode() {
        let root = root_for("stress");
        let cap = 8*MIB;
        let mut j=Journal::new(root.clone(),"a".repeat(32),cap,0,86_400_000).unwrap();
        let start=1_800_000_000_000;
        let timer=Instant::now();
        let mut peak=0; let mut produced=0;
        for k in 0..1440u64 {
            let m=start+k*60_000;
            let rows:Vec<_>=(0..260).map(|i|fixture_row(i,m,k*1000+i as u64*37)).collect();
            j.write(m,&rows,m+65_000).unwrap();
            let actual:u64=fs::read_dir(&root).unwrap().map(|e| {
                let e=e.unwrap();
                assert!(!e.file_name().to_string_lossy().ends_with(".tmp"));
                e.metadata().unwrap().len()
            }).sum();
            assert_eq!(actual,j.stats.bytes+j.stats.unmanaged_bytes);
            assert!(actual<=cap);
            peak=peak.max(actual);
            // Cumulative compressed output, including evicted segments.
            produced=j.stats.bytes+j.stats.bytes_evicted;
        }
        assert!(j.stats.capacity_evictions>0);
        assert_eq!(j.stats.written,1440);
        assert_eq!(j.stats.newest_minute_ms,Some(start+1439*60_000));
        let mut decoded_count=0;
        for e in fs::read_dir(&root).unwrap() {
            let e=e.unwrap();
            if e.path().extension().is_some_and(|x|x=="gz") {
                let mut rows=0;
                for line in BufReader::new(GzDecoder::new(File::open(e.path()).unwrap())).lines() {
                    let row:Row=serde_json::from_str(&line.unwrap()).unwrap();
                    assert_eq!(row.buy,row.levels.iter().map(|l|l.1).sum::<u128>());
                    assert_eq!(row.sell,row.levels.iter().map(|l|l.2).sum::<u128>());
                    assert_eq!(row.quote,row.levels.iter().map(|l|l.0 as u128*(l.1+l.2)).sum::<u128>());
                    rows+=1;
                }
                assert_eq!(rows,260);
                decoded_count+=rows;
            }
        }
        assert_eq!(decoded_count,j.stats.retained_segments*260);
        println!("STORAGE_STRESS minutes=1440 rows=374400 levels=4492800 produced_bytes={produced} peak_bytes={peak} retained_segments={} evicted={} decoded_rows={decoded_count} max_write_ms={} elapsed_ms={}",j.stats.retained_segments,j.stats.evicted,j.stats.max_write_ms,timer.elapsed().as_millis());
        j.trim(start+2*86_400_000,0).unwrap();
        assert_eq!(j.stats.bytes,0);
        assert!(j.stats.age_evictions>0);
        drop(j);fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn journal_crash_cleanup_lock_conflict_and_real_cap_accounting() {
        let root=root_for("crash");
        fs::create_dir_all(&root).unwrap();
        let boot="b".repeat(32);let m=1_800_000_000_000;
        let orphan=root.join(format!("minute-{m}-{boot}-000001.jsonl.tmp"));
        fs::write(&orphan,b"partial gzip").unwrap();
        let other=root.join("unrelated.txt");fs::write(&other,b"keep").unwrap();
        let mut j=Journal::new(root.clone(),boot.clone(),600*MIB,0,86_400_000).unwrap();
        assert!(!orphan.exists());assert_eq!(j.stats.orphan_temps_removed,1);
        assert!(Journal::new(root.clone(),"c".repeat(32),MIB,0,100).is_err());
        let old=root.join(format!("minute-{m}-{}-000001.jsonl.gz","d".repeat(32)));
        File::create(&old).unwrap().set_len(600*MIB-1024).unwrap(); // sparse accounting boundary, not a valid gzip
        j.write(m+60_000,&[fixture_row(0,m+60_000,1)],m+125_000).unwrap();
        assert!(!old.exists());assert_eq!(j.stats.capacity_evictions,1);
        assert_eq!(fs::read(&other).unwrap(),b"keep");
        let conflict=root.join(format!("minute-{}-{boot}-000002.jsonl.gz",m+120_000));
        fs::write(&conflict,b"existing").unwrap();
        assert!(j.write(m+120_000,&[],m+185_000).is_err());
        assert_eq!(fs::read(conflict).unwrap(),b"existing");
        drop(j);
        let mut j=Journal::new(root.clone(),"c".repeat(32),600*MIB,u64::MAX,86_400_000).unwrap();
        assert!(j.trim(m+185_000,1).is_err());
        assert_eq!(fs::read(other).unwrap(),b"keep");
        drop(j);fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn bounded_writer_and_failed_segment_cleanup() {
        let root=root_for("bounded");
        let mut j=Journal::new(root.clone(),"e".repeat(32),128,0,80_000).unwrap();
        let m=1_800_000_000_000;
        assert!(j.write(m,&[fixture_row(1,m,9)],m+65_000).is_err());
        assert_eq!(j.stats.written,0);
        assert_eq!(fs::read_dir(&root).unwrap().count(),1); // lock only
        let file=File::create(root.join("direct")).unwrap();
        let mut bounded=BoundedFile {file,remaining:5};
        bounded.write_all(b"12345").unwrap();
        assert!(bounded.write_all(b"6").is_err());
        assert_eq!(bounded.file.metadata().unwrap().len(),5);
        drop(bounded);drop(j);fs::remove_dir_all(root).unwrap();
    }

    // Intentionally explicit: not part of Docker builds; exercises physical
    // disk pressure at the actual cap, rather than a sparse-file simulation.
    #[test]
    #[ignore = "heavy offline 600 MiB physical storage qualification"]
    fn physical_production_cap_dense_stress() {
        let root=root_for("physical");
        let cap=600*MIB;
        let mut j=Journal::new(root.clone(),"f".repeat(32),cap,150*MIB,86_400_000).unwrap();
        let start=1_800_000_000_000;
        let timer=Instant::now();
        let mut rng=123456789u64;
        let mut random=|| {rng ^= rng<<13; rng ^= rng>>7; rng ^= rng<<17; rng};
        let mut peak=0;
        let mut processed=0;
        for k in 0..400u64 {
            let m=start+k*60_000;
            let rows:Vec<_>=(0..260).map(|i| {
                let mut r=fixture_row(i,m,k*1000+i as u64*37);
                r.levels=(0..384).map(|j| (10000+j,random() as u128+1,random() as u128+1,2)).collect();
                r.high=10383;r.close=10383;r.count=768;r.last_id=r.first_id+767;
                r.buy=r.levels.iter().map(|l|l.1).sum();r.sell=r.levels.iter().map(|l|l.2).sum();
                r.quote=r.levels.iter().map(|l|l.0 as u128*(l.1+l.2)).sum();
                r
            }).collect();
            j.write(m,&rows,m+65_000).unwrap();
            let actual:u64=fs::read_dir(&root).unwrap().map(|e| {
                let e=e.unwrap();assert!(!e.file_name().to_string_lossy().ends_with(".tmp"));
                e.metadata().unwrap().len()
            }).sum();
            assert_eq!(actual,j.stats.bytes+j.stats.unmanaged_bytes);assert!(actual<=cap);
            peak=peak.max(actual);processed+=99840;
            if j.stats.capacity_evictions>=5 {break;}
        }
        assert!(j.stats.capacity_evictions>=5,"no actual cap pressure");
        let newest=fs::read_dir(&root).unwrap().map(|e|e.unwrap().path())
            .filter(|p|p.extension().is_some_and(|x|x=="gz")).max().unwrap();
        let mut n=0;
        for line in BufReader::new(GzDecoder::new(File::open(newest).unwrap())).lines() {
            let r:Row=serde_json::from_str(&line.unwrap()).unwrap();
            assert_eq!(r.levels.len(),384);
            jackal_collector::summarize(&[r.clone()],r.minute_ms,r.minute_ms+60_000).unwrap();
            n+=1;
        }
        assert_eq!(n,260);
        println!("PHYSICAL_STRESS segments={} levels={processed} produced_bytes={} peak_bytes={peak} retained={} evicted={} max_write_ms={} elapsed_ms={}",j.stats.written,j.stats.bytes+j.stats.bytes_evicted,j.stats.retained_segments,j.stats.evicted,j.stats.max_write_ms,timer.elapsed().as_millis());
        drop(j);fs::remove_dir_all(root).unwrap();
    }

}
