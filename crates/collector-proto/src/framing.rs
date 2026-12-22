//! Bounded `OBC4` binary frame encoder and streaming decoder.
//!
//! Frame layout (18-byte fixed big-endian prefix):
//! - bytes 0..4:  magic `OBC4`
//! - byte  4:     frame_version (`1`)
//! - byte  5:     frame_type (`1=MANIFEST`, `2=SEGMENT`, `3=SUMMARY`, `4=ERROR`)
//! - bytes 6..10: header_len (`u32` BE, `1..=16384`)
//! - bytes 10..18: payload_len (`u64` BE, `0..=16_777_216`; `0` for control frames)
//! - header:      UTF-8 JSON header (`header_len` bytes)
//! - payload:     exact original immutable gzip bytes (`payload_len` bytes)

use crate::{
    sha256_hex, V4ErrorFrame, V4ManifestFrame, V4SegmentHeader, V4SummaryFrame, FRAME_MAGIC,
    FRAME_VERSION, MAX_HEADER_BYTES, MAX_SEGMENT_COMPRESSED_BYTES,
};
use anyhow::{bail, ensure, Context, Result};
use std::io::{Read, Write};

pub const FRAME_PREFIX_LEN: usize = 18;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Manifest = 1,
    Segment = 2,
    Summary = 3,
    Error = 4,
}

impl FrameType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Manifest),
            2 => Ok(Self::Segment),
            3 => Ok(Self::Summary),
            4 => Ok(Self::Error),
            _ => bail!("unknown OBC4 frame_type {v}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Obc4Frame {
    Manifest(V4ManifestFrame),
    Segment {
        header: V4SegmentHeader,
        gzip_bytes: Vec<u8>,
    },
    Summary(V4SummaryFrame),
    Error(V4ErrorFrame),
}

pub fn encode_prefix(frame_type: FrameType, header_len: usize, payload_len: u64) -> Result<[u8; FRAME_PREFIX_LEN]> {
    ensure!(
        (1..=MAX_HEADER_BYTES).contains(&header_len),
        "OBC4 header_len {header_len} out of bounds"
    );
    match frame_type {
        FrameType::Segment => ensure!(
            (1..=MAX_SEGMENT_COMPRESSED_BYTES).contains(&payload_len),
            "OBC4 segment payload_len {payload_len} out of bounds"
        ),
        _ => ensure!(payload_len == 0, "OBC4 control frame must have payload_len == 0"),
    }
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    prefix[0..4].copy_from_slice(&FRAME_MAGIC);
    prefix[4] = FRAME_VERSION;
    prefix[5] = frame_type as u8;
    prefix[6..10].copy_from_slice(&(header_len as u32).to_be_bytes());
    prefix[10..18].copy_from_slice(&payload_len.to_be_bytes());
    Ok(prefix)
}

pub fn write_manifest_frame<W: Write>(w: &mut W, manifest: &V4ManifestFrame) -> Result<u64> {
    let header = serde_json::to_vec(manifest)?;
    let prefix = encode_prefix(FrameType::Manifest, header.len(), 0)?;
    w.write_all(&prefix)?;
    w.write_all(&header)?;
    Ok((FRAME_PREFIX_LEN + header.len()) as u64)
}

pub fn write_summary_frame<W: Write>(w: &mut W, summary: &V4SummaryFrame) -> Result<u64> {
    let header = serde_json::to_vec(summary)?;
    let prefix = encode_prefix(FrameType::Summary, header.len(), 0)?;
    w.write_all(&prefix)?;
    w.write_all(&header)?;
    Ok((FRAME_PREFIX_LEN + header.len()) as u64)
}

pub fn write_error_frame<W: Write>(w: &mut W, err: &V4ErrorFrame) -> Result<u64> {
    let header = serde_json::to_vec(err)?;
    let prefix = encode_prefix(FrameType::Error, header.len(), 0)?;
    w.write_all(&prefix)?;
    w.write_all(&header)?;
    Ok((FRAME_PREFIX_LEN + header.len()) as u64)
}

/// Stream a segment frame from any reader in bounded chunks (64 KiB buffer) without
/// buffering the entire compressed file in memory.
pub fn stream_segment_frame<W: Write, R: Read>(
    w: &mut W,
    header: &V4SegmentHeader,
    reader: &mut R,
) -> Result<u64> {
    header.validate(header.compressed_bytes)?;
    let hdr_bytes = serde_json::to_vec(header)?;
    let prefix = encode_prefix(FrameType::Segment, hdr_bytes.len(), header.compressed_bytes)?;
    w.write_all(&prefix)?;
    w.write_all(&hdr_bytes)?;
    let mut buf = [0u8; 64 * 1024];
    let mut sent = 0u64;
    loop {
        let remaining = header
            .compressed_bytes
            .checked_sub(sent)
            .context("stream overrun")?;
        if remaining == 0 {
            break;
        }
        let max_read = buf.len().min(remaining as usize);
        let n = reader.read(&mut buf[..max_read])?;
        if n == 0 {
            bail!(
                "segment truncated during stream: expected {} sent {}",
                header.compressed_bytes,
                sent
            );
        }
        w.write_all(&buf[..n])?;
        sent += n as u64;
    }
    Ok(FRAME_PREFIX_LEN as u64 + hdr_bytes.len() as u64 + sent)
}

pub fn write_segment_frame<W: Write>(
    w: &mut W,
    header: &V4SegmentHeader,
    gzip_bytes: &[u8],
) -> Result<u64> {
    let mut cursor = std::io::Cursor::new(gzip_bytes);
    stream_segment_frame(w, header, &mut cursor)
}

/// Decoded frame header info before payload read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedPrefix {
    pub frame_type: FrameType,
    pub header_len: usize,
    pub payload_len: u64,
}

pub fn decode_prefix(prefix: &[u8; FRAME_PREFIX_LEN]) -> Result<ParsedPrefix> {
    ensure!(prefix[0..4] == FRAME_MAGIC, "bad OBC4 magic");
    ensure!(
        prefix[4] == FRAME_VERSION,
        "unsupported OBC4 frame_version {}",
        prefix[4]
    );
    let frame_type = FrameType::from_u8(prefix[5])?;
    let header_len = u32::from_be_bytes([prefix[6], prefix[7], prefix[8], prefix[9]]) as usize;
    let payload_len = u64::from_be_bytes([
        prefix[10], prefix[11], prefix[12], prefix[13], prefix[14], prefix[15], prefix[16],
        prefix[17],
    ]);
    ensure!(
        (1..=MAX_HEADER_BYTES).contains(&header_len),
        "OBC4 header_len {header_len} out of bounds"
    );
    match frame_type {
        FrameType::Segment => ensure!(
            (1..=MAX_SEGMENT_COMPRESSED_BYTES).contains(&payload_len),
            "OBC4 segment payload_len {payload_len} out of bounds"
        ),
        _ => ensure!(payload_len == 0, "OBC4 control frame non-zero payload"),
    }
    Ok(ParsedPrefix {
        frame_type,
        header_len,
        payload_len,
    })
}

/// Read one complete bounded `OBC4` frame from a synchronous reader.
/// Returns `Ok(None)` strictly on clean EOF before the first byte of the prefix.
/// Returns `(frame, wire_bytes_consumed)` so callers account exact transfer bytes.
pub fn read_frame<R: Read>(r: &mut R) -> Result<Option<(Obc4Frame, u64)>> {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    let mut got = 0usize;
    while got < FRAME_PREFIX_LEN {
        let n = r.read(&mut prefix[got..])?;
        if n == 0 {
            if got == 0 {
                return Ok(None);
            }
            bail!("truncated OBC4 prefix ({got}/{FRAME_PREFIX_LEN} bytes)");
        }
        got += n;
    }
    let meta = decode_prefix(&prefix)?;
    let mut hdr_bytes = vec![0u8; meta.header_len];
    r.read_exact(&mut hdr_bytes)
        .context("truncated OBC4 header")?;
    let total_wire = FRAME_PREFIX_LEN as u64 + meta.header_len as u64 + meta.payload_len;
    match meta.frame_type {
        FrameType::Manifest => {
            let m: V4ManifestFrame = serde_json::from_slice(&hdr_bytes).context("bad manifest JSON")?;
            Ok(Some((Obc4Frame::Manifest(m), total_wire)))
        }
        FrameType::Summary => {
            let s: V4SummaryFrame = serde_json::from_slice(&hdr_bytes).context("bad summary JSON")?;
            Ok(Some((Obc4Frame::Summary(s), total_wire)))
        }
        FrameType::Error => {
            let e: V4ErrorFrame = serde_json::from_slice(&hdr_bytes).context("bad error JSON")?;
            Ok(Some((Obc4Frame::Error(e), total_wire)))
        }
        FrameType::Segment => {
            let header: V4SegmentHeader =
                serde_json::from_slice(&hdr_bytes).context("bad segment header JSON")?;
            header.validate(meta.payload_len)?;
            let mut gzip_bytes = vec![0u8; meta.payload_len as usize];
            r.read_exact(&mut gzip_bytes)
                .context("truncated OBC4 segment payload")?;
            let actual_sha = sha256_hex(&gzip_bytes);
            ensure!(
                actual_sha == header.sha256,
                "OBC4 segment sha256 mismatch: expected {} got {}",
                header.sha256,
                actual_sha
            );
            Ok(Some((Obc4Frame::Segment { header, gzip_bytes }, total_wire)))
        }
    }
}

/// Read an entire `OBC4` pack stream, verifying that a terminal `SUMMARY` marker was
/// received. Returns an error on mid-stream truncation while also returning every
/// completely verified frame parsed before the interruption so callers can persist
/// verified progress without rolling back complete segments.
pub struct StreamReadOutcome {
    pub manifest: Option<V4ManifestFrame>,
    pub segments: Vec<(V4SegmentHeader, Vec<u8>)>,
    pub summary: Option<V4SummaryFrame>,
    pub errors: Vec<V4ErrorFrame>,
    pub wire_bytes: u64,
    pub stream_error: Option<String>,
}

pub fn read_pack_stream<R: Read>(r: &mut R) -> StreamReadOutcome {
    let mut out = StreamReadOutcome {
        manifest: None,
        segments: Vec::new(),
        summary: None,
        errors: Vec::new(),
        wire_bytes: 0,
        stream_error: None,
    };
    loop {
        match read_frame(r) {
            Ok(None) => {
                if out.summary.is_none() {
                    out.stream_error = Some("missing terminal SUMMARY frame".into());
                }
                break;
            }
            Ok(Some((frame, bytes))) => {
                out.wire_bytes += bytes;
                match frame {
                    Obc4Frame::Manifest(m) => {
                        if out.manifest.is_some() {
                            out.stream_error = Some("duplicate MANIFEST frame".into());
                            break;
                        }
                        out.manifest = Some(m);
                    }
                    Obc4Frame::Segment { header, gzip_bytes } => {
                        out.segments.push((header, gzip_bytes));
                    }
                    Obc4Frame::Error(e) => {
                        out.errors.push(e);
                    }
                    Obc4Frame::Summary(s) => {
                        out.summary = Some(s);
                        break;
                    }
                }
            }
            Err(e) => {
                out.stream_error = Some(format!("{e:#}"));
                break;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HostPressureState, QualityStatus, RangeOutcome, RangeStatus};

    #[test]
    fn roundtrip_and_corruption_checks() {
        let payload = b"synthetic-immutable-gz-bytes";
        let sha = sha256_hex(payload);
        let id = crate::format_v4_segment_id(
            1_800_000_000_000,
            1_800_000_300_000,
            &"a".repeat(32),
            0,
            0,
            1,
            &sha,
        );
        let seg = V4SegmentHeader {
            id,
            shard: 0,
            boot_id: "a".repeat(32),
            lane: "flow".into(),
            start_ms: 1_800_000_000_000,
            end_ms: 1_800_000_300_000,
            interval_ms: 300_000,
            symbol_partition: 0,
            part: 0,
            expected_parts: 1,
            revision: 0,
            seq: 1,
            schema_version: 2,
            metadata_epoch: 1,
            compression: "gzip".into(),
            compressed_bytes: payload.len() as u64,
            sha256: sha,
            row_count: 1,
            seal_ms: 1_800_000_305_000,
            publish_ms: 1_800_000_306_000,
            quality: QualityStatus::ObservedContiguous,
            has_off_tick_prices: false,
            supersedes_sha256: None,
        };
        let summary = V4SummaryFrame {
            request_id: "r1".into(),
            shard: 0,
            catalog_generation: 7,
            segments_sent: 1,
            payload_bytes_sent: payload.len() as u64,
            frame_bytes_sent: 0,
            truncated: false,
            truncation_reason: None,
            continuation: None,
            ranges: vec![RangeOutcome {
                lane: "flow".into(),
                start_ms: 1_800_000_000_000,
                end_ms: 1_800_000_300_000,
                status: RangeStatus::Satisfied,
                matched_segments: 1,
                sent_segments: 1,
                evicted_before_fetch: 0,
                missing_intervals: vec![],
                evicted_reason: None,
                oldest_retained_ms: Some(1_800_000_000_000),
                newest_retained_ms: Some(1_800_000_000_000),
            }],
            server_ms: 1_800_000_306_001,
            host_state: HostPressureState::Normal,
            retry_after_ms: None,
        };
        let mut buf = Vec::new();
        write_segment_frame(&mut buf, &seg, payload).unwrap();
        write_summary_frame(&mut buf, &summary).unwrap();

        let res = read_pack_stream(&mut std::io::Cursor::new(&buf));
        assert!(res.stream_error.is_none());
        assert_eq!(res.segments.len(), 1);
        assert_eq!(res.segments[0].1, payload);
        assert_eq!(res.summary.unwrap().catalog_generation, 7);

        // Truncated packet must fail completion
        let trunc = read_pack_stream(&mut std::io::Cursor::new(&buf[..buf.len() - 5]));
        assert!(trunc.stream_error.is_some());
        assert_eq!(trunc.segments.len(), 1); // first complete frame preserved!

        // Corrupted payload byte must fail checksum
        let mut bad = buf.clone();
        let seg_only_len = buf.len() - {
            let mut sbuf = Vec::new();
            write_summary_frame(&mut sbuf, &summary).unwrap();
            sbuf.len()
        };
        bad[seg_only_len - 1] ^= 0x01;
        let corrupt = read_pack_stream(&mut std::io::Cursor::new(&bad));
        assert!(corrupt.stream_error.is_some());
        assert!(corrupt.segments.is_empty());

        // Malicious header length must be rejected
        let mut malicious = [0u8; FRAME_PREFIX_LEN];
        malicious[0..4].copy_from_slice(&FRAME_MAGIC);
        malicious[4] = FRAME_VERSION;
        malicious[5] = FrameType::Segment as u8;
        malicious[6..10].copy_from_slice(&((MAX_HEADER_BYTES as u32) + 1).to_be_bytes());
        malicious[10..18].copy_from_slice(&10u64.to_be_bytes());
        assert!(decode_prefix(&malicious).is_err());
    }
}
