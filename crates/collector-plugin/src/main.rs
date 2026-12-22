//! Standalone Windows/Linux executable for Local Rust Plugin V1.
//!
//! Subcommands:
//! - `sync-once`       : run one incremental priority sync + retention + dirty daily rollup
//! - `daemon`          : continuously sync on configured interval until interrupted
//! - `status`          : read-only DB, disk, budget, manifest and optional integrity report
//! - `coverage`        : read-only gap, boot-seam and symbol-coverage report
//! - `range`           : read-only exact paginated row query + optional 4-tuple level ladder
//! - `export-snapshot` : write immutable canonical snapshot + SHA-256 manifest
//! - `prune`           : run retention & WAL checkpoint explicitly

use anyhow::Result;
use clap::{Parser, Subcommand};
use collector_plugin::{
    config::{BandwidthPolicy, PluginConfig},
    consumer,
    db::PluginDb,
    sync::{now_ms, SyncEngine},
};
use std::{
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc},
};

#[derive(Parser)]
#[command(name = "collector-plugin", version = "0.1.0")]
#[command(about = "OpenBot Local Rust Plugin V1 — standalone collector sync & read-only query CLI")]
struct Cli {
    /// Path to plugin JSON configuration file (no secrets embedded).
    #[arg(long)]
    config: Option<PathBuf>,
    /// Override database path (for read-only queries without config file).
    #[arg(long)]
    db: Option<PathBuf>,
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a single incremental synchronization cycle.
    SyncOnce {
        /// Override current UTC timestamp in ms (for deterministic fixture testing).
        #[arg(long)]
        now_ms: Option<u64>,
    },
    /// Run continuous background synchronization until SIGINT/SIGTERM/Ctrl-C.
    Daemon,
    /// Read-only status diagnostic.
    Status {
        #[arg(long)]
        integrity: bool,
    },
    /// Read-only coverage and gap report.
    Coverage {
        #[arg(long)]
        lane: String,
        #[arg(long)]
        start_ms: u64,
        #[arg(long)]
        end_ms: u64,
        #[arg(long)]
        symbol: Option<String>,
    },
    /// Read-only exact range query.
    Range {
        #[arg(long)]
        lane: String,
        #[arg(long)]
        symbol: Option<String>,
        #[arg(long)]
        start_ms: u64,
        #[arg(long)]
        end_ms: u64,
        #[arg(long)]
        levels: bool,
        #[arg(long, default_value_t = 1000)]
        limit: usize,
        /// Output format: `json` (single envelope with summary) or `jsonl` (constant-memory stream).
        #[arg(long, default_value = "json")]
        format: String,
    },
    /// Export an immutable canonical snapshot + receipt-digest manifest.
    ExportSnapshot {
        #[arg(long)]
        lane: String,
        #[arg(long)]
        symbol: Option<String>,
        #[arg(long)]
        start_ms: u64,
        #[arg(long)]
        end_ms: u64,
        #[arg(long)]
        levels: bool,
        #[arg(long)]
        out: PathBuf,
    },
    /// Run retention pruning and WAL checkpoint.
    Prune {
        #[arg(long)]
        now_ms: Option<u64>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Command::SyncOnce { now_ms: override_ts } => {
            let cfg_path = cli.config.ok_or_else(|| anyhow::anyhow!("--config required"))?;
            let cfg = PluginConfig::load(&cfg_path)?;
            let db_path = cli.db.unwrap_or_else(|| PathBuf::from(&cfg.db_path));
            let mut db = PluginDb::open_writer(&db_path)?;
            let mut engine = SyncEngine::new(cfg)?;
            let rep = engine.run_once(&mut db, override_ts.unwrap_or_else(now_ms))?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Command::Daemon => {
            let cfg_path = cli.config.ok_or_else(|| anyhow::anyhow!("--config required"))?;
            let cfg = PluginConfig::load(&cfg_path)?;
            let db_path = cli.db.unwrap_or_else(|| PathBuf::from(&cfg.db_path));
            let mut db = PluginDb::open_writer(&db_path)?;
            let mut engine = SyncEngine::new(cfg)?;
            let stop = Arc::new(AtomicBool::new(false));
            engine.run_daemon(&mut db, stop)?;
        }
        Command::Status { integrity } => {
            let (db_path, bw) = match cli.config {
                Some(ref p) => {
                    let c = PluginConfig::load(p)?;
                    (cli.db.unwrap_or_else(|| PathBuf::from(&c.db_path)), c.bandwidth)
                }
                None => (
                    cli.db.ok_or_else(|| anyhow::anyhow!("--db or --config required"))?,
                    BandwidthPolicy::default(),
                ),
            };
            let db = PluginDb::open_readonly(&db_path)?;
            let rep = consumer::status_report(&db, &bw, now_ms(), integrity)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Command::Coverage { lane, start_ms, end_ms, symbol } => {
            let db_path = resolve_db_path(cli.config.as_deref(), cli.db)?;
            let db = PluginDb::open_readonly(&db_path)?;
            let rep = consumer::coverage_report(&db, &lane, start_ms, end_ms, symbol.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Command::Range { lane, symbol, start_ms, end_ms, levels, limit, format } => {
            let db_path = resolve_db_path(cli.config.as_deref(), cli.db)?;
            let db = PluginDb::open_readonly(&db_path)?;
            if format == "jsonl" {
                let stdout = std::io::stdout();
                let mut w = std::io::BufWriter::with_capacity(64 * 1024, stdout.lock());
                let meta = consumer::range_query_jsonl(
                    &db,
                    &lane,
                    symbol.as_deref(),
                    start_ms,
                    end_ms,
                    levels,
                    if limit == 0 { None } else { Some(limit) },
                    &mut w,
                )?;
                eprintln!("{}", serde_json::to_string(&meta)?);
            } else {
                let rep = consumer::range_query(&db, &lane, symbol.as_deref(), start_ms, end_ms, levels, limit)?;
                println!("{}", serde_json::to_string_pretty(&rep)?);
            }
        }
        Command::ExportSnapshot { lane, symbol, start_ms, end_ms, levels, out } => {
            let db_path = resolve_db_path(cli.config.as_deref(), cli.db)?;
            let db = PluginDb::open_readonly(&db_path)?;
            let rep = consumer::export_snapshot(&db, &lane, symbol.as_deref(), start_ms, end_ms, levels, &out)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Command::Prune { now_ms: override_ts } => {
            let cfg_path = cli.config.ok_or_else(|| anyhow::anyhow!("--config required"))?;
            let cfg = PluginConfig::load(&cfg_path)?;
            let db_path = cli.db.unwrap_or_else(|| PathBuf::from(&cfg.db_path));
            let mut db = PluginDb::open_writer(&db_path)?;
            let pruned = db.run_retention(&cfg, override_ts.unwrap_or_else(now_ms))?;
            println!("{}", serde_json::json!({"pruned_rows": pruned, "disk": db.disk_stats().total_bytes}));
        }
    }
    Ok(())
}

fn resolve_db_path(config: Option<&std::path::Path>, db: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(d) = db {
        return Ok(d);
    }
    if let Some(p) = config {
        let c = PluginConfig::load(p)?;
        return Ok(PathBuf::from(c.db_path));
    }
    anyhow::bail!("--db or --config required")
}
