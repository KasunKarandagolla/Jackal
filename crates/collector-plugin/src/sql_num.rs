//! Lossless SQLite encoding/decoding for exact `u64`, `u128`, `boot_id` (16B) and `sha256` (32B).
//!
//! Values within `0..=i64::MAX` are stored as native SQLite `INTEGER` (1–8 bytes).
//! Values exceeding `i64::MAX` are stored as minimal unsigned big-endian `BLOB` (8–16 bytes).
//! SQLite preserves the storage class (`INTEGER` vs `BLOB`), guaranteeing zero ambiguity and
//! zero floating-point substitution across the full `0..=u128::MAX` domain.

use anyhow::{bail, ensure, Context, Result};
use rusqlite::types::{Value, ValueRef};

pub fn encode_u64(v: u64) -> Value {
    if v <= i64::MAX as u64 {
        Value::Integer(v as i64)
    } else {
        let be = v.to_be_bytes();
        Value::Blob(be.to_vec())
    }
}

pub fn decode_u64(v: ValueRef<'_>) -> Result<u64> {
    match v {
        ValueRef::Integer(n) => {
            ensure!(n >= 0, "negative integer for u64");
            Ok(n as u64)
        }
        ValueRef::Blob(b) => {
            ensure!(!b.is_empty() && b.len() <= 8, "invalid u64 blob len {}", b.len());
            let mut out = 0u64;
            for &byte in b {
                out = (out << 8) | byte as u64;
            }
            Ok(out)
        }
        _ => bail!("unexpected SQLite storage class for u64"),
    }
}

pub fn encode_u128(v: u128) -> Value {
    if v <= i64::MAX as u128 {
        Value::Integer(v as i64)
    } else {
        let be = v.to_be_bytes();
        let first_nz = be.iter().position(|&b| b != 0).unwrap_or(15);
        Value::Blob(be[first_nz..].to_vec())
    }
}

pub fn decode_u128(v: ValueRef<'_>) -> Result<u128> {
    match v {
        ValueRef::Integer(n) => {
            ensure!(n >= 0, "negative integer for u128");
            Ok(n as u128)
        }
        ValueRef::Blob(b) => {
            ensure!(!b.is_empty() && b.len() <= 16, "invalid u128 blob len {}", b.len());
            let mut out = 0u128;
            for &byte in b {
                out = (out << 8) | byte as u128;
            }
            Ok(out)
        }
        _ => bail!("unexpected SQLite storage class for u128"),
    }
}

pub fn hex_to_bytes(hex: &str, expected_bytes: usize) -> Result<Vec<u8>> {
    ensure!(hex.len() == expected_bytes * 2, "hex length mismatch");
    let mut out = Vec::with_capacity(expected_bytes);
    let raw = hex.as_bytes();
    for i in (0..raw.len()).step_by(2) {
        let hi = from_hex_digit(raw[i])?;
        let lo = from_hex_digit(raw[i + 1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn from_hex_digit(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => bail!("invalid hex digit"),
    }
}

pub fn encode_opt_u64(v: Option<u64>) -> Value {
    match v {
        Some(n) => encode_u64(n),
        None => Value::Null,
    }
}

pub fn decode_opt_u64(v: ValueRef<'_>) -> Result<Option<u64>> {
    match v {
        ValueRef::Null => Ok(None),
        other => Ok(Some(decode_u64(other).context("opt u64")?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_extremes() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute("CREATE TABLE t (u64v, u128v)", []).unwrap();
        for (a, b) in [
            (0u64, 0u128),
            (i64::MAX as u64, i64::MAX as u128),
            (i64::MAX as u64 + 1, i64::MAX as u128 + 1),
            (u64::MAX, u64::MAX as u128),
            (u64::MAX, u128::MAX),
            (42, 100_000_000_000_000_000_000_000_000_000u128),
        ] {
            conn.execute("DELETE FROM t", []).unwrap();
            conn.execute("INSERT INTO t VALUES(?1, ?2)", (encode_u64(a), encode_u128(b)))
                .unwrap();
            let (ra, rb) = conn
                .query_row("SELECT u64v, u128v FROM t", [], |r| {
                    Ok((decode_u64(r.get_ref(0)?).unwrap(), decode_u128(r.get_ref(1)?).unwrap()))
                })
                .unwrap();
            assert_eq!(ra, a);
            assert_eq!(rb, b);
        }
    }
}
