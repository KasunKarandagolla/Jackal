//! Lossless compact binary encoding for sparse 4-tuple price levels
//! and bounded gzip segment decoding. Zero floating point, full u64/u128 fidelity.

use crate::{
    validate_wire_record, PriceLevel, WireRecord, MAX_RECORD_LEVELS, MAX_SEGMENT_DECODED_BYTES,
    MAX_SEGMENT_LINE_BYTES, MAX_SEGMENT_ROWS,
};
use anyhow::{bail, ensure, Context, Result};
use flate2::{
    read::{GzDecoder, ZlibDecoder},
    write::ZlibEncoder,
    Compression,
};
use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Read, Write},
};

const LEVEL_BLOB_MAGIC: u8 = 0x4C; // 'L'
const LEVEL_BLOB_VERSION: u8 = 1;

fn write_uleb128(out: &mut Vec<u8>, mut v: u128) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn read_uleb128(data: &[u8], pos: &mut usize) -> Result<u128> {
    let mut result = 0u128;
    let mut shift = 0u32;
    loop {
        ensure!(*pos < data.len(), "truncated varint");
        let byte = data[*pos];
        *pos += 1;
        let low = (byte & 0x7f) as u128;
        if shift == 126 {
            ensure!(low <= 0x03, "u128 varint overflow");
        } else {
            ensure!(shift < 126, "u128 varint too long");
        }
        result |= low << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

/// Encode strictly sorted 4-tuple levels using delta-varint + zlib(fast).
/// Preserves exact `(u64, u128, u128, u64)` without JSON overhead or rounding.
pub fn encode_levels_compact(levels: &[PriceLevel]) -> Result<Vec<u8>> {
    ensure!(levels.len() <= MAX_RECORD_LEVELS, "level count exceeds cap");
    let mut raw = Vec::with_capacity(2 + levels.len() * 12);
    raw.push(LEVEL_BLOB_MAGIC);
    raw.push(LEVEL_BLOB_VERSION);
    write_uleb128(&mut raw, levels.len() as u128);
    let mut prev_p = 0u64;
    for &(p, b, s, n) in levels {
        ensure!(p > prev_p, "levels must be strictly increasing");
        let dp = p - prev_p;
        prev_p = p;
        write_uleb128(&mut raw, dp as u128);
        write_uleb128(&mut raw, b);
        write_uleb128(&mut raw, s);
        write_uleb128(&mut raw, n as u128);
    }
    let mut enc = ZlibEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&raw)?;
    Ok(enc.finish()?)
}

/// Decode compact zlib delta-varint level blob with strict expanded-size bound.
pub fn decode_levels_compact(blob: &[u8]) -> Result<Vec<PriceLevel>> {
    const MAX_EXPANDED: u64 = 32 * 1024 * 1024;
    let dec = ZlibDecoder::new(blob);
    let mut raw = Vec::new();
    dec.take(MAX_EXPANDED + 1).read_to_end(&mut raw)?;
    ensure!((raw.len() as u64) <= MAX_EXPANDED, "level blob zip bomb");
    ensure!(
        raw.len() >= 3 && raw[0] == LEVEL_BLOB_MAGIC && raw[1] == LEVEL_BLOB_VERSION,
        "invalid level blob header"
    );
    let mut pos = 2usize;
    let count = usize::try_from(read_uleb128(&raw, &mut pos)?).context("level count overflow")?;
    ensure!(count <= MAX_RECORD_LEVELS, "decoded level count exceeds cap");
    let mut out = Vec::with_capacity(count);
    let mut prev_p = 0u64;
    for _ in 0..count {
        let dp = u64::try_from(read_uleb128(&raw, &mut pos)?).context("price delta overflow")?;
        let p = prev_p.checked_add(dp).context("price overflow")?;
        ensure!(p > prev_p, "non-increasing decoded price");
        prev_p = p;
        let b = read_uleb128(&raw, &mut pos)?;
        let s = read_uleb128(&raw, &mut pos)?;
        let n = u64::try_from(read_uleb128(&raw, &mut pos)?).context("count overflow")?;
        out.push((p, b, s, n));
    }
    ensure!(pos == raw.len(), "trailing bytes in level blob");
    Ok(out)
}

/// Stream-decode a gzip `.jsonl.gz` segment with strict bounds on decoded bytes,
/// line length, row count, duplicate symbols, and full 4-tuple conservation.
pub fn decode_and_validate_segment(
    gzip_bytes: &[u8],
    lane: &str,
    expected_start_ms: u64,
    allowed_symbols: Option<&HashSet<String>>,
) -> Result<Vec<WireRecord>> {
    let gz = GzDecoder::new(gzip_bytes);
    let mut reader = BufReader::with_capacity(64 * 1024, gz);
    let mut line = Vec::with_capacity(1024);
    let mut total_decoded = 0u64;
    let mut seen_symbols = HashSet::new();
    let mut records = Vec::new();
    loop {
        line.clear();
        let n = read_bounded_line(&mut reader, &mut line, MAX_SEGMENT_LINE_BYTES)?;
        if n == 0 {
            break;
        }
        total_decoded = total_decoded
            .checked_add(n as u64)
            .context("decoded bytes overflow")?;
        ensure!(
            total_decoded <= MAX_SEGMENT_DECODED_BYTES,
            "segment decoded size exceeds 128 MiB bound"
        );
        let rec: WireRecord = serde_json::from_slice(&line).context("invalid JSONL record")?;
        validate_wire_record(&rec, lane, expected_start_ms, allowed_symbols)?;
        ensure!(
            seen_symbols.insert(rec.row.symbol.clone()),
            "duplicate symbol {} in segment",
            rec.row.symbol
        );
        ensure!(
            records.len() < MAX_SEGMENT_ROWS,
            "segment row count exceeds cap"
        );
        records.push(rec);
    }
    ensure!(!records.is_empty(), "empty segment");
    Ok(records)
}

fn read_bounded_line<R: BufRead>(r: &mut R, buf: &mut Vec<u8>, max: usize) -> Result<usize> {
    let mut read = 0usize;
    loop {
        let chunk = r.fill_buf()?;
        if chunk.is_empty() {
            return Ok(read);
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            ensure!(read + take <= max, "JSONL line exceeds bounded limit");
            buf.extend_from_slice(&chunk[..take]);
            r.consume(take);
            return Ok(read + take);
        }
        let take = chunk.len();
        ensure!(read + take <= max, "JSONL line exceeds bounded limit");
        buf.extend_from_slice(chunk);
        r.consume(take);
        read += take;
    }
}

/// Verify canonical level list conservation (4-tuple).
pub fn verify_levels_conservation(
    levels: &[PriceLevel],
    tick_units: u64,
    expected_buy: u128,
    expected_sell: u128,
    expected_quote: u128,
    expected_count: u64,
) -> Result<()> {
    ensure!(tick_units > 0, "tick_units must be positive");
    let (mut b_sum, mut s_sum, mut q_sum, mut c_sum) = (0u128, 0u128, 0u128, 0u64);
    let mut prev = 0u64;
    for &(p, b, s, n) in levels {
        let vol = b.checked_add(s).context("volume overflow")?;
        if p <= prev || p % tick_units != 0 || vol == 0 || n == 0 {
            bail!("invalid price level");
        }
        prev = p;
        b_sum = b_sum.checked_add(b).context("buy sum overflow")?;
        s_sum = s_sum.checked_add(s).context("sell sum overflow")?;
        q_sum = q_sum
            .checked_add((p as u128).checked_mul(vol).context("quote overflow")?)
            .context("quote sum overflow")?;
        c_sum = c_sum.checked_add(n).context("count sum overflow")?;
    }
    ensure!(
        (b_sum, s_sum, q_sum, c_sum) == (expected_buy, expected_sell, expected_quote, expected_count),
        "level conservation mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_levels_roundtrip_u128_max() {
        let levels = vec![
            (1, 0, u128::MAX / 2, 1),
            (320_810, 100_000_000_000_000_000_001u128, 42, 7),
            (u64::MAX, 1, u128::MAX, u64::MAX),
        ];
        let blob = encode_levels_compact(&levels).unwrap();
        let back = decode_levels_compact(&blob).unwrap();
        assert_eq!(back, levels);
    }

    #[test]
    fn reject_zip_bomb_bounded() {
        // 40 MiB of zeros compresses tiny, must fail decode_levels_compact 32 MiB cap.
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::best());
        let zeros = vec![0u8; 64 * 1024];
        for _ in 0..640 {
            enc.write_all(&zeros).unwrap();
        }
        let bomb = enc.finish().unwrap();
        assert!(bomb.len() < 100_000);
        assert!(decode_levels_compact(&bomb).is_err());
    }
}
