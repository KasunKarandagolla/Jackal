//! Shared telemetry, cgroup resource inspection, and API byte/error counters.

use serde_json::{json, Value};
use std::{
    fs,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

#[derive(Default)]
pub struct ApiCounters {
    pub requests_total: AtomicU64,
    pub v4_pull_requests: AtomicU64,
    pub v4_status_requests: AtomicU64,
    pub segments_served: AtomicU64,
    pub payload_bytes_sent: AtomicU64,
    pub frame_bytes_sent: AtomicU64,
    pub v1_bytes_sent: AtomicU64,
    pub errors_429: AtomicU64,
    pub errors_503: AtomicU64,
    pub errors_other: AtomicU64,
    pub evicted_mid_pack: AtomicU64,
    pub stream_timeouts: AtomicU64,
    pub queue_high_water_bytes: AtomicU64,
    pub current_queue_bytes: AtomicU64,
}

impl ApiCounters {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn update_queue_high_water(&self, bytes: u64) {
        self.current_queue_bytes.store(bytes, Ordering::Relaxed);
        let mut prev = self.queue_high_water_bytes.load(Ordering::Relaxed);
        while bytes > prev {
            match self.queue_high_water_bytes.compare_exchange_weak(
                prev,
                bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(cur) => prev = cur,
            }
        }
    }

    pub fn snapshot(&self) -> Value {
        json!({
            "requests_total": self.requests_total.load(Ordering::Relaxed),
            "v4_pull_requests": self.v4_pull_requests.load(Ordering::Relaxed),
            "v4_status_requests": self.v4_status_requests.load(Ordering::Relaxed),
            "segments_served": self.segments_served.load(Ordering::Relaxed),
            "payload_bytes_sent": self.payload_bytes_sent.load(Ordering::Relaxed),
            "frame_bytes_sent": self.frame_bytes_sent.load(Ordering::Relaxed),
            "v1_bytes_sent": self.v1_bytes_sent.load(Ordering::Relaxed),
            "errors_429": self.errors_429.load(Ordering::Relaxed),
            "errors_503": self.errors_503.load(Ordering::Relaxed),
            "errors_other": self.errors_other.load(Ordering::Relaxed),
            "evicted_mid_pack": self.evicted_mid_pack.load(Ordering::Relaxed),
            "stream_timeouts": self.stream_timeouts.load(Ordering::Relaxed),
            "queue_bytes": self.current_queue_bytes.load(Ordering::Relaxed),
            "queue_high_water_bytes": self.queue_high_water_bytes.load(Ordering::Relaxed),
        })
    }
}

/// Read actual cgroup memory usage (v2 or v1), falling back to `/proc/self/status` VmRSS.
pub fn memory_current_bytes() -> Option<u64> {
    if let Some(v) = [
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ]
    .iter()
    .find_map(|p| fs::read_to_string(p).ok()?.trim().parse::<u64>().ok())
    {
        return Some(v);
    }
    let status = fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        let rest = line.strip_prefix("VmRSS:")?.trim();
        let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
        Some(kb.saturating_mul(1024))
    })
}

/// Read actual cgroup memory limit (v2 or v1). Returns `None` if unlimited ("max").
pub fn memory_limit_bytes() -> Option<u64> {
    for p in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(raw) = fs::read_to_string(p) {
            let s = raw.trim();
            if s != "max" {
                if let Ok(v) = s.parse::<u64>() {
                    if v < (1u64 << 60) {
                        return Some(v);
                    }
                }
            }
        }
    }
    None
}

/// Read cgroup CPU usage microseconds (v2 `usage_usec` or v1 `cpuacct.usage` / 1000).
pub fn cpu_usage_usec() -> Option<u64> {
    if let Ok(s) = fs::read_to_string("/sys/fs/cgroup/cpu.stat") {
        if let Some(v) = s.lines().find_map(|line| {
            let (k, v) = line.split_once(' ')?;
            if k == "usage_usec" {
                v.parse().ok()
            } else {
                None
            }
        }) {
            return Some(v);
        }
    }
    if let Ok(s) = fs::read_to_string("/sys/fs/cgroup/cpuacct/cpuacct.usage") {
        if let Ok(ns) = s.trim().parse::<u64>() {
            return Some(ns / 1_000);
        }
    }
    None
}

/// Read full cgroup CPU stats including CFS throttling counters.
pub fn cpu_stat() -> Value {
    let mut m = serde_json::Map::new();
    for path in [
        "/sys/fs/cgroup/cpu.stat",
        "/sys/fs/cgroup/cpu/cpu.stat",
    ] {
        if let Ok(s) = fs::read_to_string(path) {
            for line in s.lines() {
                if let Some((k, v)) = line.split_once(' ') {
                    if let Ok(n) = v.parse::<u64>() {
                        m.insert(k.into(), json!(n));
                    }
                }
            }
            break;
        }
    }
    if let Ok(s) = fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        m.insert("cpu_max".into(), json!(s.trim()));
    }
    Value::Object(m)
}
