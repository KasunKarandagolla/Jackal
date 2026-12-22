//! Persistent rolling 24-hour bandwidth accounting (includes retries, headers, and failures).

use crate::config::{BandwidthPolicy, DAY_MS};
use anyhow::Result;
use rusqlite::{params, Connection};
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct BudgetSnapshot {
    pub used_24h_bytes: u64,
    pub failed_24h_bytes: u64,
    pub tx_24h_bytes: u64,
    pub rx_24h_bytes: u64,
    pub soft_limit_bytes: u64,
    pub hard_limit_bytes: u64,
    pub remaining_hard_bytes: u64,
    pub soft_exceeded: bool,
    pub hard_exceeded: bool,
    pub unmetered_mode: bool,
}

#[allow(clippy::too_many_arguments)]
pub fn record_transfer(
    conn: &Connection,
    ts_ms: u64,
    shard: u8,
    endpoint: &str,
    tx_bytes: u64,
    rx_bytes: u64,
    succeeded: bool,
    http_status: Option<u16>,
    note: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO bandwidth_journal(ts_ms, shard, endpoint, tx_bytes, rx_bytes, succeeded, http_status, note)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            ts_ms as i64,
            shard as i64,
            endpoint,
            tx_bytes as i64,
            rx_bytes as i64,
            if succeeded { 1i64 } else { 0i64 },
            http_status.map(|s| s as i64),
            note
        ],
    )?;
    Ok(())
}

pub fn snapshot(conn: &Connection, policy: &BandwidthPolicy, now_ms: u64) -> Result<BudgetSnapshot> {
    let since = now_ms.saturating_sub(DAY_MS);
    let (tx, rx, failed): (i64, i64, i64) = conn.query_row(
        "SELECT COALESCE(SUM(tx_bytes),0), COALESCE(SUM(rx_bytes),0),
                COALESCE(SUM(CASE WHEN succeeded=0 THEN tx_bytes+rx_bytes ELSE 0 END),0)
         FROM bandwidth_journal WHERE ts_ms >= ?1",
        params![since as i64],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let tx_u = tx.max(0) as u64;
    let rx_u = rx.max(0) as u64;
    let used = tx_u.saturating_add(rx_u);
    let hard = if policy.unmetered_catchup_enabled {
        policy.unmetered_hard_bytes_24h
    } else {
        policy.hard_bytes_24h
    };
    let soft = if policy.unmetered_catchup_enabled {
        hard.saturating_mul(9) / 10
    } else {
        policy.soft_bytes_24h
    };
    Ok(BudgetSnapshot {
        used_24h_bytes: used,
        failed_24h_bytes: failed.max(0) as u64,
        tx_24h_bytes: tx_u,
        rx_24h_bytes: rx_u,
        soft_limit_bytes: soft,
        hard_limit_bytes: hard,
        remaining_hard_bytes: hard.saturating_sub(used),
        soft_exceeded: used >= soft,
        hard_exceeded: used >= hard,
        unmetered_mode: policy.unmetered_catchup_enabled,
    })
}

/// Decide maximum payload bytes permissible for the next request.
/// Reserves `core_reserve_bytes` against backfill/optional requests so live core always has room.
pub fn max_allowed_payload(snap: &BudgetSnapshot, is_live_core: bool, core_reserve_bytes: u64) -> Option<u64> {
    if snap.hard_exceeded {
        return None;
    }
    let est_overhead = 64 * 1024u64;
    if is_live_core {
        let avail = snap.remaining_hard_bytes.saturating_sub(est_overhead);
        if avail < 32 * 1024 {
            None
        } else {
            Some(avail)
        }
    } else {
        if snap.soft_exceeded {
            return None;
        }
        let avail = snap
            .remaining_hard_bytes
            .saturating_sub(core_reserve_bytes)
            .saturating_sub(est_overhead);
        if avail < 64 * 1024 {
            None
        } else {
            Some(avail)
        }
    }
}
