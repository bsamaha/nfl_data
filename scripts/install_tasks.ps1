$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
$PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $PythonExe)) {
    throw "Virtual environment Python not found at '$PythonExe'. Run 'uv sync' in '$RepoRoot' first."
}

$TodayMidnight = (Get-Date).Date

$CaptureTrigger = New-ScheduledTaskTrigger -Once -At $TodayMidnight -RepetitionInterval (New-TimeSpan -Minutes 10)
$CaptureAction = New-ScheduledTaskAction -Execute $PythonExe -Argument "-m nfl_lake bronze capture --auto" -WorkingDirectory $RepoRoot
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

$CompactBuildCmd = '& ".\.venv\Scripts\python.exe" -m nfl_lake bronze compact; $cc = $LASTEXITCODE; if ($cc -ne 0) { exit $cc }; if (Test-Path -LiteralPath "data\bronze\markets\observations") { & ".\.venv\Scripts\python.exe" -m nfl_lake silver build markets; $sm = $LASTEXITCODE; if ($sm -ne 0) { exit $sm }; & ".\.venv\Scripts\python.exe" -m nfl_lake gold build market-signals; $gm = $LASTEXITCODE; if ($gm -ne 0) { exit $gm } }; exit 0'
$EncodedCompactBuildCmd = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($CompactBuildCmd))
$CompactTrigger = New-ScheduledTaskTrigger -Once -At ($TodayMidnight.AddMinutes(5)) -RepetitionInterval (New-TimeSpan -Hours 1)
$CompactAction = New-ScheduledTaskAction -Execute "powershell.exe" -Argument "-NoProfile -NonInteractive -EncodedCommand $EncodedCompactBuildCmd" -WorkingDirectory $RepoRoot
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

$BackfillSyncCmd = '& ".\.venv\Scripts\python.exe" -m nfl_lake bronze backfill; $bf = $LASTEXITCODE; & ".\.venv\Scripts\python.exe" -m nfl_lake sync; $sc = $LASTEXITCODE; if ($bf -ne 0) { exit $bf }; if ($sc -eq 3) { exit 0 }; exit $sc'
$EncodedBackfillSyncCmd = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($BackfillSyncCmd))
$DailyTrigger = New-ScheduledTaskTrigger -Daily -At "04:03"
$DailyAction = New-ScheduledTaskAction -Execute "powershell.exe" -Argument "-NoProfile -NonInteractive -EncodedCommand $EncodedBackfillSyncCmd" -WorkingDirectory $RepoRoot
$DailySettings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -StartWhenAvailable `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-ScheduledTask `
    -TaskName "NFLData_DailyBackfillAndSync" `
    -Trigger $DailyTrigger `
    -Action $DailyAction `
    -Settings $DailySettings `
    -Description "Daily NFL market backfill and medallion lake sync" `
    -Force | Out-Null
