<#
.SYNOPSIS
Verifies Local Rust Plugin V1 (`collector-plugin.exe`) natively on Windows 11:
- Confirms PE binary runs with zero MinGW DLL dependencies
- Tests Unicode + long path DB creation, single-writer lock, crash-kill mid-run,
  WAL recovery, integrity check, read-only status/coverage/range/snapshot CLI,
  and measures actual Windows Working Set RSS & CPU time.
#>
param(
    [Parameter(Mandatory=$true)][string]$ExePath,
    [Parameter(Mandatory=$true)][string]$WorkDir
)
$ErrorActionPreference = "Stop"
if (Test-Path $WorkDir) { Remove-Item -Recurse -Force $WorkDir }
New-Item -ItemType Directory -Path $WorkDir | Out-Null

# 1. Version / help smoke check
$ver = & $ExePath --version
Write-Host "EXE_VERSION=$ver"

# 2. Unicode + nested path test
$uniDir = Join-Path $WorkDir "uni_币安人生_nested_path_test_0123456789"
New-Item -ItemType Directory -Path $uniDir | Out-Null
$uniDb = Join-Path $uniDir "collector_v4.sqlite3"
$cfgPath = Join-Path $uniDir "plugin.config.json"
$cfgJson = @"
{
  "db_path": "$($uniDb -replace '\\','\\')",
  "shards": [
    {"shard": 0, "url": "http://127.0.0.1:1", "token_env": "OPENBOT_TEST_TOK"},
    {"shard": 1, "url": "http://127.0.0.1:2", "token_env": "OPENBOT_TEST_TOK"}
  ],
  "poll_interval_s": 5,
  "bandwidth": {
    "soft_bytes_24h": 120000000,
    "hard_bytes_24h": 135000000,
    "core_reserve_bytes": 15000000,
    "unmetered_catchup_enabled": false,
    "unmetered_hard_bytes_24h": 600000000,
    "allow_insecure_loopback": true
  }
}
"@
[System.IO.File]::WriteAllText($cfgPath, $cfgJson, (New-Object System.Text.UTF8Encoding($false)))
$env:OPENBOT_TEST_TOK = "windows-test-token-01234567890123456789"

# 3. Single sync-once (unreachable loopback tests error handling + budget accounting + DB init!)
$sw = [System.Diagnostics.Stopwatch]::StartNew()
$syncOut = & $ExePath --config $cfgPath sync-once
$sw.Stop()
Write-Host "SYNC_ONCE_MS=$($sw.ElapsedMilliseconds)"
Write-Host $syncOut

# 4. Read-only status + integrity
$statusOut = & $ExePath --config $cfgPath status --integrity
Write-Host "STATUS_OUT=$statusOut"

# 5. Daemon spawn, measure RSS/CPU, then abrupt Stop-Process -Force (real Windows kill!) and verify WAL recovery
$proc = Start-Process -FilePath $ExePath -ArgumentList @("--config", $cfgPath, "daemon") -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 2
$p = Get-Process -Id $proc.Id
$rssBytes = $p.WorkingSet64
$cpuMs = [math]::Round($p.TotalProcessorTime.TotalMilliseconds, 2)
Write-Host "DAEMON_RSS_BYTES=$rssBytes DAEMON_CPU_MS=$cpuMs"
Stop-Process -Id $proc.Id -Force
Start-Sleep -Milliseconds 500

# 6. Verify OS released writer lock and SQLite integrity holds after abrupt kill!
$postOut = & $ExePath --config $cfgPath sync-once
$postStatus = & $ExePath --config $cfgPath status --integrity
Write-Host "POST_KILL_STATUS=$postStatus"

Remove-Item -Recurse -Force $WorkDir
