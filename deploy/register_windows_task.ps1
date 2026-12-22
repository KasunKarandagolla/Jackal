<#
.SYNOPSIS
Registers OpenBot Local Rust Plugin V1 as a per-user Windows Scheduled Task
(logon startup + automatic restart on failure, NO administrator rights required).
Does NOT execute automatically unless you pass -Apply.
Tokens must be stored separately in Windows user environment or Credential Manager.
#>
param(
    [string]$ExePath = "C:\OpenBotCollectorV4\bin\collector-plugin.exe",
    [string]$ConfigPath = "C:\OpenBotCollectorV4\plugin.config.json",
    [string]$TaskName = "OpenBot-CollectorPlugin-V1",
    [switch]$Apply
)

$action = New-ScheduledTaskAction -Execute $ExePath -Argument "--config `"$ConfigPath`" daemon"
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -MultipleInstances IgnoreNew

if (-not $Apply) {
    Write-Host "DRY RUN: would register Scheduled Task '$TaskName' running:"
    Write-Host "  $ExePath --config `"$ConfigPath`" daemon"
    Write-Host "Re-run with -Apply after reviewing plugin.config.json and setting env tokens."
    exit 0
}

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Description "OpenBot Local Rust Plugin V1 standalone collector sync" -Force
Write-Host "Registered '$TaskName'. Start manually with: Start-ScheduledTask -TaskName '$TaskName'"
