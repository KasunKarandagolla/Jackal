//! Runtime configuration for Local Rust Plugin V1 (zero embedded secrets).

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path};

pub const DEFAULT_SOFT_BUDGET_BYTES: u64 = 120_000_000; // 120 MB decimal (provisional)
pub const DEFAULT_HARD_BUDGET_BYTES: u64 = 135_000_000; // 135 MB decimal (provisional; 15 MB reserve vs 150 MB target)
pub const DEFAULT_CORE_RESERVE_BYTES: u64 = 15_000_000;
pub const DEFAULT_SOFT_DISK_BYTES: u64 = 1_536 * 1024 * 1024; // 1.5 GiB
pub const DEFAULT_HARD_DISK_BYTES: u64 = 2_048 * 1024 * 1024; // 2.0 GiB
pub const DEFAULT_FREE_FLOOR_BYTES: u64 = 256 * 1024 * 1024;  // 256 MiB
pub const DAY_MS: u64 = 86_400_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShardEndpoint {
    pub shard: u8,
    pub url: String,
    /// Environment variable name holding the bearer token (never store raw secret in config JSON).
    pub token_env: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetentionPolicy {
    #[serde(default = "default_flow_days")]
    pub flow_days: u64,
    #[serde(default = "default_profile_days")]
    pub profile_days: u64,
    #[serde(default = "default_benchmark_days")]
    pub benchmark_days: u64,
    #[serde(default = "default_focus_days")]
    pub focus_days: u64,
    #[serde(default = "default_daily_days")]
    pub daily_days: u64,
    #[serde(default = "default_metadata_days")]
    pub metadata_days: u64,
}

fn default_flow_days() -> u64 { 7 }
fn default_profile_days() -> u64 { 3 }
fn default_benchmark_days() -> u64 { 3 }
fn default_focus_days() -> u64 { 1 }
fn default_daily_days() -> u64 { 14 }
fn default_metadata_days() -> u64 { 30 }

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            flow_days: 7,
            profile_days: 3,
            benchmark_days: 3,
            focus_days: 1,
            daily_days: 14,
            metadata_days: 30,
        }
    }
}

impl RetentionPolicy {
    pub fn validate(&self) -> Result<()> {
        for (name, d) in [
            ("flow_days", self.flow_days),
            ("profile_days", self.profile_days),
            ("benchmark_days", self.benchmark_days),
            ("focus_days", self.focus_days),
            ("daily_days", self.daily_days),
            ("metadata_days", self.metadata_days),
        ] {
            ensure!((1..=30).contains(&d), "{name} must be within 1..=30 days");
        }
        Ok(())
    }

    pub fn age_ms_for_lane(&self, lane: &str) -> u64 {
        let days = match lane {
            "flow" => self.flow_days,
            "profile" => self.profile_days,
            "benchmark" => self.benchmark_days,
            "focus" => self.focus_days,
            "daily" => self.daily_days,
            _ => self.metadata_days,
        };
        days * DAY_MS
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BandwidthPolicy {
    #[serde(default = "default_soft_bw")]
    pub soft_bytes_24h: u64,
    #[serde(default = "default_hard_bw")]
    pub hard_bytes_24h: u64,
    #[serde(default = "default_core_res")]
    pub core_reserve_bytes: u64,
    /// When true and owner explicitly configures unmetered Wi-Fi, allow higher catch-up cap.
    #[serde(default)]
    pub unmetered_catchup_enabled: bool,
    #[serde(default = "default_unmetered_hard")]
    pub unmetered_hard_bytes_24h: u64,
    /// Allow HTTP loopback strictly for offline local fixture testing.
    #[serde(default)]
    pub allow_insecure_loopback: bool,
}

fn default_soft_bw() -> u64 { DEFAULT_SOFT_BUDGET_BYTES }
fn default_hard_bw() -> u64 { DEFAULT_HARD_BUDGET_BYTES }
fn default_core_res() -> u64 { DEFAULT_CORE_RESERVE_BYTES }
fn default_unmetered_hard() -> u64 { 600_000_000 }

impl Default for BandwidthPolicy {
    fn default() -> Self {
        Self {
            soft_bytes_24h: DEFAULT_SOFT_BUDGET_BYTES,
            hard_bytes_24h: DEFAULT_HARD_BUDGET_BYTES,
            core_reserve_bytes: DEFAULT_CORE_RESERVE_BYTES,
            unmetered_catchup_enabled: false,
            unmetered_hard_bytes_24h: 600_000_000,
            allow_insecure_loopback: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PluginConfig {
    pub db_path: String,
    pub shards: Vec<ShardEndpoint>,
    #[serde(default = "default_poll_s")]
    pub poll_interval_s: u64,
    #[serde(default = "default_warmup_h")]
    pub warm_start_hours: u64,
    #[serde(default = "default_soft_disk")]
    pub soft_disk_bytes: u64,
    #[serde(default = "default_hard_disk")]
    pub hard_disk_bytes: u64,
    #[serde(default = "default_free_floor")]
    pub free_space_floor_bytes: u64,
    #[serde(default = "default_wal_limit")]
    pub wal_checkpoint_bytes: u64,
    #[serde(default)]
    pub retention: RetentionPolicy,
    #[serde(default)]
    pub bandwidth: BandwidthPolicy,
    #[serde(default)]
    pub focus_enabled: bool,
}

fn default_poll_s() -> u64 {
    60
}
fn default_warmup_h() -> u64 {
    6
}
fn default_soft_disk() -> u64 {
    DEFAULT_SOFT_DISK_BYTES
}
fn default_hard_disk() -> u64 {
    DEFAULT_HARD_DISK_BYTES
}
fn default_free_floor() -> u64 {
    DEFAULT_FREE_FLOOR_BYTES
}
fn default_wal_limit() -> u64 {
    64 * 1024 * 1024
}

impl PluginConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
        let trimmed = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
        let cfg: Self = serde_json::from_str(trimmed).context("parse config JSON")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(!self.db_path.is_empty(), "db_path required");
        ensure!(self.shards.len() == 2, "exactly two shards required");
        let mut seen = [false; 2];
        for s in &self.shards {
            ensure!(s.shard <= 1 && !seen[s.shard as usize], "invalid/duplicate shard");
            seen[s.shard as usize] = true;
            validate_origin(&s.url, self.bandwidth.allow_insecure_loopback)?;
            ensure!(!s.token_env.is_empty(), "token_env required");
        }
        ensure!(self.poll_interval_s >= 1 && self.poll_interval_s <= 3600, "poll_interval_s bounds");
        ensure!(self.soft_disk_bytes > 0 && self.hard_disk_bytes >= self.soft_disk_bytes, "disk bounds");
        ensure!(self.bandwidth.soft_bytes_24h <= self.bandwidth.hard_bytes_24h, "bandwidth bounds");
        self.retention.validate()?;
        Ok(())
    }

    pub fn resolve_token(&self, ep: &ShardEndpoint) -> Result<String> {
        let tok = std::env::var(&ep.token_env)
            .with_context(|| format!("missing env token {}", ep.token_env))?;
        ensure!(tok.len() >= 32, "token in {} must be >=32 chars", ep.token_env);
        Ok(tok)
    }
}

pub fn validate_origin(url: &str, allow_insecure_loopback: bool) -> Result<()> {
    let trimmed = url.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        ensure!(!rest.is_empty() && !rest.contains('@') && !rest.contains('?') && !rest.contains('#'), "invalid HTTPS origin");
        ensure!(!rest.contains('/'), "HTTPS origin must not contain path");
        return Ok(());
    }
    if allow_insecure_loopback {
        if let Some(rest) = trimmed.strip_prefix("http://") {
            let host = rest.split(':').next().unwrap_or("");
            ensure!(
                (host == "127.0.0.1" || host == "localhost")
                    && !rest.contains('@')
                    && !rest.contains('?')
                    && !rest.contains('/')
                    && !rest.contains('#'),
                "insecure HTTP allowed strictly on loopback fixtures"
            );
            return Ok(());
        }
    }
    anyhow::bail!("HTTPS origin required (got unsupported scheme)")
}
