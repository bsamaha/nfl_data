[CmdletBinding()]
param(
    [Alias("RepoRoot")][string]$WorktreeRoot = "",
    [string]$LakeRoot = "",
    [switch]$SkipHeartbeatTask
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
. (Join-Path $PSScriptRoot "_job_common.ps1")

$RepoRoot = Resolve-RepoRoot -RepoRoot $WorktreeRoot -ScriptRoot $PSScriptRoot

$PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $PythonExe)) { throw "Virtual environment Python not found at '$PythonExe'. Run 'uv sync' in '$RepoRoot' first." }
$WrapperScript = Join-Path $RepoRoot "scripts\run_scheduled_job.ps1"
if (-not (Test-Path -LiteralPath $WrapperScript)) { throw "Scheduled job wrapper not found at '$WrapperScript'." }
$HeartbeatScript = Join-Path $RepoRoot "scripts\check_job_heartbeat.ps1"
if ((-not $SkipHeartbeatTask) -and (-not (Test-Path -LiteralPath $HeartbeatScript))) { throw "Heartbeat check script not found at '$HeartbeatScript'." }
$HiddenLauncher = Join-Path $RepoRoot "scripts\run_hidden.vbs"
if (-not (Test-Path -LiteralPath $HiddenLauncher)) { throw "Hidden launcher not found at '$HiddenLauncher'." }

$ResolvedLakeRoot = Resolve-LakeRoot -LakeRoot $LakeRoot -ResolvedRepoRoot $RepoRoot

function Register-NflTask {
    param(
        [Parameter(Mandatory = $true)][string]$TaskName,
        [Parameter(Mandatory = $true)]$Trigger,
        [Parameter(Mandatory = $true)][string]$Argument,
        [Parameter(Mandatory = $true)][TimeSpan]$TimeLimit,
        [Parameter(Mandatory = $true)][string]$Description,
        [switch]$WakeToRun,
        [int]$RestartCount = 0,
        [TimeSpan]$RestartInterval = ([TimeSpan]::Zero)
    )
    $action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument "//B //Nologo `"$HiddenLauncher`" powershell.exe $Argument" -WorkingDirectory $RepoRoot
    $settingsParams = @{
        MultipleInstances         = "IgnoreNew"
        StartWhenAvailable        = $true
        AllowStartIfOnBatteries   = $true
        DontStopIfGoingOnBatteries = $true
        ExecutionTimeLimit        = $TimeLimit
    }
    if ($WakeToRun) {
        $settingsParams["WakeToRun"] = $true
    }
    if ($RestartCount -gt 0) {
        $settingsParams["RestartCount"] = $RestartCount
        $settingsParams["RestartInterval"] = $RestartInterval
    }
    $settings = New-ScheduledTaskSettingsSet @settingsParams
    Register-ScheduledTask -TaskName $TaskName -Trigger $Trigger -Action $action -Settings $settings -Description $Description -Force | Out-Null
}

function Format-WrapperArgs {
    param([Parameter(Mandatory = $true)][string]$JobName, [Parameter(Mandatory = $true)][string]$ScriptText)
    $encoded = ConvertTo-EncodedPowerShell -ScriptText (Add-SilentProgressPreference -ScriptText $ScriptText)
    return "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$WrapperScript`" -JobName `"$JobName`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`" -EncodedScript $encoded"
}

$TodayMidnight = (Get-Date).Date

Unregister-ScheduledTask -TaskName "NFLData_BronzeCapture" -Confirm:$false -ErrorAction SilentlyContinue

$StreamCmd = '& ".\.venv\Scripts\python.exe" -m nfl_lake bronze stream; exit $LASTEXITCODE'
$StreamTriggers = @(
    (New-ScheduledTaskTrigger -AtLogOn),
    (New-ScheduledTaskTrigger -Once -At $TodayMidnight -RepetitionInterval (New-TimeSpan -Minutes 15))
)
Register-NflTask -TaskName "NFLData_StreamCollector" `
    -Trigger $StreamTriggers `
    -Argument (Format-WrapperArgs -JobName "NFLData_StreamCollector" -ScriptText $StreamCmd) `
    -TimeLimit ([TimeSpan]::Zero) `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -Description "Run persistent hybrid NFL market stream collector daemon with logon and watchdog triggers"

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
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    & ".\.venv\Scripts\python.exe" -m nfl_lake gold build market-signals
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
exit 0
'@
Register-NflTask -TaskName "NFLData_BronzeCompact" `
    -Trigger (New-ScheduledTaskTrigger -Once -At ($TodayMidnight.AddMinutes(5)) -RepetitionInterval (New-TimeSpan -Hours 1)) `
    -Argument (Format-WrapperArgs -JobName "NFLData_BronzeCompact" -ScriptText $CompactBuildCmd) `
    -TimeLimit (New-TimeSpan -Minutes 30) `
    -Description "Compact closed-hour market spool rows and rebuild Silver/Gold market tables"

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
Register-NflTask -TaskName "NFLData_DailyBackfillAndSync" `
    -Trigger (New-ScheduledTaskTrigger -Daily -At "04:03") `
    -Argument (Format-WrapperArgs -JobName "NFLData_DailyBackfillAndSync" -ScriptText $BackfillSyncCmd) `
    -TimeLimit (New-TimeSpan -Hours 2) `
    -Description "Daily NFL market backfill and medallion lake sync" `
    -WakeToRun

if (-not $SkipHeartbeatTask) {
    Register-NflTask -TaskName "NFLData_JobHeartbeat" `
        -Trigger (New-ScheduledTaskTrigger -Once -At ($TodayMidnight.AddMinutes(2)) -RepetitionInterval (New-TimeSpan -Minutes 15)) `
        -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$HeartbeatScript`" -RepoRoot `"$RepoRoot`" -LakeRoot `"$ResolvedLakeRoot`"" `
        -TimeLimit (New-TimeSpan -Minutes 5) `
        -Description "Check stream collector, compaction, and daily sync job heartbeats"
}

Write-LakeWriterMarker -LakeRoot $ResolvedLakeRoot -CheckoutRoot $RepoRoot
