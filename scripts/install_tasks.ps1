[CmdletBinding()]
param(
    [Alias("RepoRoot")]
    [string]$WorktreeRoot = "",

    [string]$LakeRoot = "",

    [switch]$SkipHeartbeatTask
)

$ErrorActionPreference = "Stop"

$ScriptRepoRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = if (-not [string]::IsNullOrWhiteSpace($WorktreeRoot)) {
    [System.IO.Path]::GetFullPath($WorktreeRoot)
} elseif ((Split-Path -Leaf $ScriptRepoRoot) -eq "nfl_data-prod") {
    $ScriptRepoRoot
} else {
    Join-Path (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)) "nfl_data-prod"
}

$PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $PythonExe)) {
    throw "Virtual environment Python not found at '$PythonExe'. Run 'uv sync' in '$RepoRoot' first."
}

$WrapperScript = Join-Path $RepoRoot "scripts\run_scheduled_job.ps1"
if (-not (Test-Path -LiteralPath $WrapperScript)) {
    throw "Scheduled job wrapper not found at '$WrapperScript'."
}

$HeartbeatScript = Join-Path $RepoRoot "scripts\check_job_heartbeat.ps1"
if ((-not $SkipHeartbeatTask) -and (-not (Test-Path -LiteralPath $HeartbeatScript))) {
    throw "Heartbeat check script not found at '$HeartbeatScript'."
}

$ResolvedLakeRoot = if (-not [string]::IsNullOrWhiteSpace($LakeRoot)) {
    [System.IO.Path]::GetFullPath($LakeRoot)
} elseif (-not [string]::IsNullOrWhiteSpace($env:NFL_LAKE_ROOT)) {
    [System.IO.Path]::GetFullPath($env:NFL_LAKE_ROOT)
} else {
    [System.IO.Path]::GetFullPath((Join-Path (Split-Path -Parent $RepoRoot) "nfl_data\data"))
}

function Encode-PowerShellScript {
    param([Parameter(Mandatory = $true)][string]$ScriptText)
    return [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($ScriptText))
}

$TodayMidnight = (Get-Date).Date

$CaptureCmd = '& ".\.venv\Scripts\python.exe" -m nfl_lake bronze capture --auto; exit $LASTEXITCODE'
$EncodedCaptureCmd = Encode-PowerShellScript -ScriptText $CaptureCmd
$CaptureTrigger = New-ScheduledTaskTrigger -Once -At $TodayMidnight -RepetitionInterval (New-TimeSpan -Minutes 10)
$CaptureAction = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$WrapperScript`" -JobName `"NFLData_BronzeCapture`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`" -EncodedScript $EncodedCaptureCmd" `
    -WorkingDirectory $RepoRoot
$CaptureSettings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -StartWhenAvailable `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 9)

Register-ScheduledTask `
    -TaskName "NFLData_BronzeCapture" `
    -Trigger $CaptureTrigger `
    -Action $CaptureAction `
    -Settings $CaptureSettings `
    -Description "Capture NFL market streams on kickoff-aware cadence" `
    -Force | Out-Null

$CompactBuildCmd = @'
$ErrorActionPreference = "Continue"
$compactOut = & ".\.venv\Scripts\python.exe" -m nfl_lake bronze compact 2>&1
$cc = $LASTEXITCODE
$compactLines = @($compactOut | ForEach-Object { if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.ToString() } else { "$_" } })
foreach ($line in $compactLines) { Write-Output $line }
if ($cc -ne 0) { exit $cc }
$nothingToCompact = (($compactLines -join "`n") -match 'nothing to compact')
$obsDir = Join-Path $env:NFL_LAKE_ROOT "bronze\markets\observations"
if ((-not $nothingToCompact) -and (Test-Path -LiteralPath $obsDir)) {
    & ".\.venv\Scripts\python.exe" -m nfl_lake silver build markets
    $sm = $LASTEXITCODE
    if ($sm -ne 0) { exit $sm }
    & ".\.venv\Scripts\python.exe" -m nfl_lake gold build market-signals
    $gm = $LASTEXITCODE
    if ($gm -ne 0) { exit $gm }
}
exit 0
'@
$EncodedCompactBuildCmd = Encode-PowerShellScript -ScriptText $CompactBuildCmd
$CompactTrigger = New-ScheduledTaskTrigger -Once -At ($TodayMidnight.AddMinutes(5)) -RepetitionInterval (New-TimeSpan -Hours 1)
$CompactAction = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$WrapperScript`" -JobName `"NFLData_BronzeCompact`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`" -EncodedScript $EncodedCompactBuildCmd" `
    -WorkingDirectory $RepoRoot
$CompactSettings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -StartWhenAvailable `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 30)

Register-ScheduledTask `
    -TaskName "NFLData_BronzeCompact" `
    -Trigger $CompactTrigger `
    -Action $CompactAction `
    -Settings $CompactSettings `
    -Description "Compact closed-hour market spool rows and rebuild Silver/Gold market tables" `
    -Force | Out-Null

$BackfillSyncCmd = @'
$ErrorActionPreference = "Continue"
& ".\.venv\Scripts\python.exe" -m nfl_lake bronze backfill
$bf = $LASTEXITCODE
& ".\.venv\Scripts\python.exe" -m nfl_lake sync
$sc = $LASTEXITCODE
if ($bf -ne 0) { exit $bf }
if ($sc -eq 3) { exit 0 }
exit $sc
'@
$EncodedBackfillSyncCmd = Encode-PowerShellScript -ScriptText $BackfillSyncCmd
$DailyTrigger = New-ScheduledTaskTrigger -Daily -At "04:03"
$DailyAction = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$WrapperScript`" -JobName `"NFLData_DailyBackfillAndSync`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`" -EncodedScript $EncodedBackfillSyncCmd" `
    -WorkingDirectory $RepoRoot
$DailySettings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -StartWhenAvailable `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -WakeToRun `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-ScheduledTask `
    -TaskName "NFLData_DailyBackfillAndSync" `
    -Trigger $DailyTrigger `
    -Action $DailyAction `
    -Settings $DailySettings `
    -Description "Daily NFL market backfill and medallion lake sync" `
    -Force | Out-Null

if (-not $SkipHeartbeatTask) {
    $HeartbeatTrigger = New-ScheduledTaskTrigger -Once -At ($TodayMidnight.AddMinutes(2)) -RepetitionInterval (New-TimeSpan -Minutes 15)
    $HeartbeatAction = New-ScheduledTaskAction `
        -Execute "powershell.exe" `
        -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$HeartbeatScript`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`"" `
        -WorkingDirectory $RepoRoot
    $HeartbeatSettings = New-ScheduledTaskSettingsSet `
        -MultipleInstances IgnoreNew `
        -StartWhenAvailable `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -ExecutionTimeLimit (New-TimeSpan -Minutes 5)

    Register-ScheduledTask `
        -TaskName "NFLData_JobHeartbeat" `
        -Trigger $HeartbeatTrigger `
        -Action $HeartbeatAction `
        -Settings $HeartbeatSettings `
        -Description "Check scheduled capture and daily sync job heartbeats" `
        -Force | Out-Null
}
