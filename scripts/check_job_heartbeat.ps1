[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$LakeRoot = "",
    [int]$CaptureMaxAgeMinutes = 30,
    [int]$CompactMaxAgeMinutes = 90,
    [int]$DailySyncMaxAgeHours = 26,
    [switch]$ActiveGameWindow,
    [switch]$InactiveGameWindow,
    [string]$AsOfUtc = ""
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
. (Join-Path $PSScriptRoot "_job_common.ps1")

if ($ActiveGameWindow -and $InactiveGameWindow) {
    throw "Specify at most one of -ActiveGameWindow or -InactiveGameWindow."
}

function Test-ActiveNflGameWindow {
    param(
        [Parameter(Mandatory = $true)][string]$ResolvedRepoRoot,
        [Parameter(Mandatory = $true)][string]$ResolvedLakeRoot,
        [Parameter(Mandatory = $true)][DateTime]$NowUtc
    )
    $silverGame = Join-Path $ResolvedLakeRoot "silver\nfl\game.parquet"
    $cleanSchedules = Join-Path $ResolvedLakeRoot "bronze\nflverse\clean\schedules\games.parquet"
    $pythonExe = Join-Path $ResolvedRepoRoot ".venv\Scripts\python.exe"

    if ((Test-Path -LiteralPath $pythonExe) -and ((Test-Path -LiteralPath $silverGame) -or (Test-Path -LiteralPath $cleanSchedules))) {
        $pyCode = @"
from datetime import datetime, timedelta
from pathlib import Path
import sys
from nfl_lake.bronze.streams.cadence import find_nearest_upcoming_kickoff
from nfl_lake.platform.store import LakeStore

lake = LakeStore(Path(sys.argv[1]))
now_utc = datetime.fromisoformat(sys.argv[2].replace('Z', '+00:00'))
kickoff, _ = find_nearest_upcoming_kickoff(lake, now_utc=now_utc)
print('ACTIVE' if (kickoff is not None and kickoff <= now_utc + timedelta(minutes=90)) else 'INACTIVE')
"@
        $prevEap, $prevPythonPath = $ErrorActionPreference, $env:PYTHONPATH
        $ErrorActionPreference = "Continue"
        try {
            $env:PYTHONPATH = $ResolvedRepoRoot
            $result = (& $pythonExe -c $pyCode $ResolvedLakeRoot $NowUtc.ToString("yyyy-MM-ddTHH:mm:ssZ") 2>$null | Select-Object -First 1)
            if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($result)) { return ($result.Trim() -eq "ACTIVE") }
        } finally {
            $ErrorActionPreference = $prevEap
            if ($null -eq $prevPythonPath) { Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue } else { $env:PYTHONPATH = $prevPythonPath }
        }
    }

    $centralNow = [System.TimeZoneInfo]::ConvertTimeFromUtc($NowUtc, [System.TimeZoneInfo]::FindSystemTimeZoneById("Central Standard Time"))
    if ($centralNow.Month -notin @(9, 10, 11, 12, 1, 2)) { return $false }
    $minutesOfDay = ($centralNow.Hour * 60) + $centralNow.Minute
    switch ($centralNow.DayOfWeek) {
        ([System.DayOfWeek]::Sunday) { return ($minutesOfDay -ge 690) -and ($minutesOfDay -le 1410) }
        ([System.DayOfWeek]::Thursday) { return ($minutesOfDay -ge 1110) -and ($minutesOfDay -le 1410) }
        ([System.DayOfWeek]::Monday) { return ($minutesOfDay -ge 1110) -and ($minutesOfDay -le 1410) }
        default { return $false }
    }
}

function Get-MonitoredJobStatus {
    param(
        [AllowEmptyCollection()][System.Collections.IDictionary]$StatusMap,
        [Parameter(Mandatory = $true)][DateTime]$NowUtc,
        [Parameter(Mandatory = $true)][string]$JobName,
        [Parameter(Mandatory = $true)][int]$MaxAge,
        [Parameter(Mandatory = $true)][ValidateSet("h", "m")][string]$Unit,
        [bool]$RequirePresenceAndFreshness = $true,
        [string]$Context = ""
    )
    $ctx = if ($Context) { " $Context" } else { "" }
    if ($null -eq $StatusMap -or -not $StatusMap.Contains($JobName)) {
        if ($RequirePresenceAndFreshness) {
            return [pscustomobject]@{
                JobName    = $JobName
                State      = "missing"
                Alert      = "$JobName has no recorded run$ctx (threshold: ${MaxAge}${Unit})."
                StatusLine = "STATUS: $JobName state=missing threshold=${MaxAge}${Unit}$ctx"
            }
        }
        return [pscustomobject]@{
            JobName    = $JobName
            State      = "off_window_idle"
            Alert      = $null
            StatusLine = "STATUS: $JobName state=off_window_idle threshold=${MaxAge}${Unit}_in_game_window"
        }
    }

    $entry = $StatusMap[$JobName]
    $props = $entry.PSObject.Properties
    $hasSucceeded = ($null -ne $props['succeeded'])
    $succeededOk = if ($hasSucceeded) { [bool]$entry.succeeded } else { $true }
    $hasExitCode = ($null -ne $props['exit_code'] -and $null -ne $entry.exit_code)
    $exitCodeVal = if ($hasExitCode) { [int]$entry.exit_code } else { $null }
    $exitCodeOk = if ($hasExitCode) { $exitCodeVal -eq 0 } else { $true }
    $failedRun = (-not $succeededOk) -or (-not $exitCodeOk)

    $lastSuccess = Get-LastSuccessUtc -Entry $entry
    $lastSuccessText = if ($null -ne $lastSuccess) { $lastSuccess.ToString("yyyy-MM-ddTHH:mm:ssZ") } else { "none" }
    $age = if ($null -ne $lastSuccess) {
        if ($Unit -eq "h") { ($NowUtc - $lastSuccess).TotalHours } else { ($NowUtc - $lastSuccess).TotalMinutes }
    } else {
        $null
    }
    $ageText = if ($null -ne $age) { "{0:F1}{1}" -f $age, $Unit } else { "unknown" }
    $finishedText = if ($null -ne $props['finished_at_utc'] -and -not [string]::IsNullOrWhiteSpace([string]$entry.finished_at_utc)) {
        [string]$entry.finished_at_utc
    } else {
        "unknown"
    }
    $exitDisplay = if ($null -ne $exitCodeVal) { "$exitCodeVal" } else { "unknown" }
    $succeededDisplay = if ($hasSucceeded) { "$succeededOk".ToLowerInvariant() } else { "unset" }

    $reasons = New-Object System.Collections.Generic.List[string]
    if ($failedRun) {
        $reasons.Add("latest run failed (succeeded=$succeededDisplay, exit_code=$exitDisplay, finished_at=$finishedText, last_success=$lastSuccessText)")
    }
    if ($RequirePresenceAndFreshness) {
        if ($null -eq $lastSuccess) {
            if (-not $failedRun) {
                $reasons.Add("has no recorded successful run$ctx (exit_code=$exitDisplay)")
            } else {
                $reasons.Add("has no prior successful run$ctx")
            }
        } elseif ($age -gt $MaxAge) {
            $reasons.Add(("last succeeded {0} ago at {1}{2} (exceeds {3}{4} threshold)" -f $ageText, $lastSuccessText, $ctx, $MaxAge, $Unit))
        }
    }

    if ($reasons.Count -gt 0) {
        $state = if ($failedRun) { "failed" } else { "stale" }
        return [pscustomobject]@{
            JobName    = $JobName
            State      = $state
            Alert      = "$JobName $($reasons -join '; ')."
            StatusLine = "STATUS: $JobName state=$state exit_code=$exitDisplay succeeded=$succeededDisplay last_success=$lastSuccessText age=$ageText threshold=${MaxAge}${Unit}$ctx"
        }
    }

    $state = if ($RequirePresenceAndFreshness) { "healthy" } else { "off_window_ok" }
    return [pscustomobject]@{
        JobName    = $JobName
        State      = $state
        Alert      = $null
        StatusLine = "STATUS: $JobName state=$state exit_code=$exitDisplay succeeded=$succeededDisplay last_success=$lastSuccessText age=$ageText threshold=${MaxAge}${Unit}$ctx"
    }
}

$ResolvedRepoRoot = Resolve-RepoRoot -RepoRoot $RepoRoot -ScriptRoot $PSScriptRoot
$ResolvedLakeRoot = Resolve-LakeRoot -LakeRoot $LakeRoot -ResolvedRepoRoot $ResolvedRepoRoot
$NowUtc = if (-not [string]::IsNullOrWhiteSpace($AsOfUtc)) {
    $parsedNow = Parse-UtcTimestamp -Text $AsOfUtc
    if ($null -eq $parsedNow) { throw "Invalid -AsOfUtc timestamp: '$AsOfUtc'" }
    $parsedNow
} else {
    [DateTime]::UtcNow
}
$InGameWindow = if ($ActiveGameWindow) { $true } elseif ($InactiveGameWindow) { $false } else {
    Test-ActiveNflGameWindow -ResolvedRepoRoot $ResolvedRepoRoot -ResolvedLakeRoot $ResolvedLakeRoot -NowUtc $NowUtc
}

$StatusFilePath = Join-Path (Join-Path $ResolvedLakeRoot "_logs") "job_status.json"
$alerts = New-Object System.Collections.Generic.List[string]
$statusMap = [ordered]@{}

if (-not (Test-Path -LiteralPath $StatusFilePath)) {
    $alerts.Add("Missing job status file '$StatusFilePath' (no scheduled job runs recorded).")
} else {
    $rawText = [System.IO.File]::ReadAllText($StatusFilePath, [Text.Encoding]::UTF8)
    if ([string]::IsNullOrWhiteSpace($rawText)) {
        $alerts.Add("Job status file '$StatusFilePath' is empty.")
    } else {
        try { $statusMap = ConvertFrom-JsonToOrderedMap -JsonText $rawText }
        catch { $alerts.Add("Unreadable job status file '$StatusFilePath': $($_.Exception.Message)") }
    }
}

$monitoredJobs = @(
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_BronzeCapture" -MaxAge $CaptureMaxAgeMinutes -Unit "m" -RequirePresenceAndFreshness $InGameWindow -Context "during active NFL game window"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_BronzeCompact" -MaxAge $CompactMaxAgeMinutes -Unit "m"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_DailyBackfillAndSync" -MaxAge $DailySyncMaxAgeHours -Unit "h")
)
foreach ($jobStatus in $monitoredJobs) {
    Write-Output $jobStatus.StatusLine
    if ($null -ne $jobStatus.Alert) { $alerts.Add($jobStatus.Alert) }
}

if ($alerts.Count -gt 0) {
    foreach ($alert in $alerts) { [Console]::Error.WriteLine("ALERT: $alert") }
    Write-SafeEventLog -Message "NFLData heartbeat check failed: $($alerts -join ' | ')" -EntryType "Warning" -EventId 1002
    exit 1
}

$windowLabel = if ($InGameWindow) { "active_game_window" } else { "off_window" }
Write-Output ("OK: scheduled job heartbeats healthy ({0}, checked_at={1})" -f $windowLabel, $NowUtc.ToString("yyyy-MM-ddTHH:mm:ssZ"))
exit 0
