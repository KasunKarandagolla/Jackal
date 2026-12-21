//! Local file-only analytical inspection. No cloud calls.
use anyhow::{ensure, Context, Result};
use flate2::read::GzDecoder;
use jackal_collector::{summarize, Row};
use std::{
    env,
    fs::File,
    io::{BufRead, BufReader},
};
fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let symbol = args
        .next()
        .context("usage: inspect SYMBOL START_MS END_MS SEGMENT.gz ...")?;
    let start: u64 = args.next().context("start")?.parse()?;
    let end: u64 = args.next().context("end")?.parse()?;
    let mut rows = Vec::new();
    for path in args {
        for line in BufReader::new(GzDecoder::new(File::open(path)?)).lines() {
            let line = line?;
            ensure!(line.len() <= 16 * 1024 * 1024, "line exceeds limit");
            let row: Row = serde_json::from_str(&line)?;
            if row.symbol == symbol && row.minute_ms >= start && row.minute_ms < end {
                rows.push(row);
            }
        }
    }
    let report = summarize(&rows, start, end)?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
