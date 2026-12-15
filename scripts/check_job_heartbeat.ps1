[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$LakeRoot = "",
    [int]$CollectorHeartbeatMaxAgeMinutes = 5,
    [int]$CompactMaxAgeMinutes = 90,
    [int]$DailySyncMaxAgeHours = 26,
    [int]$InjuryTrajectoryMaxAgeHours = 168,
    [int]$GamedayInactivesMaxAgeHours = 168,
    [int]$NwsWeatherMaxAgeHours = 26,
    [switch]$ActiveGameWindow,
    [switch]$InactiveGameWindow,
    [switch]$RequireIntakeJobs,
    [switch]$AllowMissingIntakeJobs,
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

function Get-StreamCollectorStatus {
    param(
        [Parameter(Mandatory = $true)][string]$HeartbeatPath,
        [AllowEmptyCollection()][System.Collections.IDictionary]$StatusMap,
        [Parameter(Mandatory = $true)][DateTime]$NowUtc,
        [Parameter(Mandatory = $true)][int]$MaxAgeMinutes,
        [bool]$RequireRunning = $true,
        [string]$Context = ""
    )
    $jobName = "NFLData_StreamCollector"
    $ctx = if ($Context) { " $Context" } else { "" }

    $jobEntry = if ($null -ne $StatusMap -and $StatusMap.Contains($jobName)) { $StatusMap[$jobName] } else { $null }
    $jobFailed = $false
    $jobFinishedUtc = $null
    $jobFinishedText = "unknown"
    $jobExitDisplay = "unknown"
    $jobSucceededDisplay = "unset"
    if ($null -ne $jobEntry) {
        $jobProps = $jobEntry.PSObject.Properties
        $hasSucceeded = ($null -ne $jobProps['succeeded'])
        $succeededOk = if ($hasSucceeded) { [bool]$jobEntry.succeeded } else { $true }
        $hasExitCode = ($null -ne $jobProps['exit_code'] -and $null -ne $jobEntry.exit_code)
        $exitCodeVal = if ($hasExitCode) { [int]$jobEntry.exit_code } else { $null }
        $exitCodeOk = if ($hasExitCode) { $exitCodeVal -eq 0 } else { $true }
        $jobFailed = (-not $succeededOk) -or (-not $exitCodeOk)
        if ($null -ne $jobProps['finished_at_utc'] -and -not [string]::IsNullOrWhiteSpace([string]$jobEntry.finished_at_utc)) {
            $jobFinishedText = [string]$jobEntry.finished_at_utc
            $jobFinishedUtc = Parse-UtcTimestamp -Text $jobFinishedText
        }
        if ($null -ne $exitCodeVal) { $jobExitDisplay = "$exitCodeVal" }
        if ($hasSucceeded) { $jobSucceededDisplay = "$succeededOk".ToLowerInvariant() }
    }

    if (-not (Test-Path -LiteralPath $HeartbeatPath)) {
        if ($jobFailed) {
            return [pscustomobject]@{
                JobName    = $jobName
                State      = "failed"
                Alert      = "$jobName latest run failed (succeeded=$jobSucceededDisplay, exit_code=$jobExitDisplay, finished_at=$jobFinishedText) and collector_heartbeat.json is missing."
                StatusLine = "STATUS: $jobName state=failed collector_state=missing exit_code=$jobExitDisplay finished_at=$jobFinishedText threshold=${MaxAgeMinutes}m$ctx"
            }
        }
        if ($RequireRunning) {
            return [pscustomobject]@{
                JobName    = $jobName
                State      = "missing"
                Alert      = "$jobName has no recorded heartbeat$ctx (threshold: ${MaxAgeMinutes}m)."
                StatusLine = "STATUS: $jobName state=missing collector_state=missing threshold=${MaxAgeMinutes}m$ctx"
            }
        }
        return [pscustomobject]@{
            JobName    = $jobName
            State      = "off_window_idle"
            Alert      = $null
            StatusLine = "STATUS: $jobName state=off_window_idle collector_state=missing threshold=${MaxAgeMinutes}m_in_game_window"
        }
    }

    $hbMap = $null
    try {
        $hbRaw = [System.IO.File]::ReadAllText($HeartbeatPath, [Text.Encoding]::UTF8)
        if ([string]::IsNullOrWhiteSpace($hbRaw)) { throw "file is empty" }
        $hbMap = ConvertFrom-JsonToOrderedMap -JsonText $hbRaw
    } catch {
        return [pscustomobject]@{
            JobName    = $jobName
            State      = "unreadable"
            Alert      = "$jobName heartbeat file '$HeartbeatPath' is unreadable ($($_.Exception.Message))."
            StatusLine = "STATUS: $jobName state=unreadable collector_state=unreadable threshold=${MaxAgeMinutes}m$ctx"
        }
    }

    $hbState = if ($hbMap.Contains("state") -and -not [string]::IsNullOrWhiteSpace([string]$hbMap["state"])) {
        ([string]$hbMap["state"]).Trim()
    } else {
        "unknown"
    }
    $updatedText = if ($hbMap.Contains("updated_at_utc") -and -not [string]::IsNullOrWhiteSpace([string]$hbMap["updated_at_utc"])) {
        [string]$hbMap["updated_at_utc"]
    } else {
        "none"
    }
    $updatedUtc = if ($updatedText -ne "none") { Parse-UtcTimestamp -Text $updatedText } else { $null }
    $ageSeconds = if ($null -ne $updatedUtc) { ($NowUtc - $updatedUtc).TotalSeconds } else { $null }
    $ageText = if ($null -ne $ageSeconds) { "{0:F0}s" -f $ageSeconds } else { "unknown" }
    $lastError = if ($hbMap.Contains("last_error") -and -not [string]::IsNullOrWhiteSpace([string]$hbMap["last_error"])) {
        [string]$hbMap["last_error"]
    } else {
        "none"
    }

    $newerJobFailure = $jobFailed -and ($null -eq $updatedUtc -or ($null -ne $jobFinishedUtc -and $jobFinishedUtc -gt $updatedUtc))
    $reasons = New-Object System.Collections.Generic.List[string]
    if ($hbState -eq "error") {
        $reasons.Add("collector heartbeat state=error (last_error=$lastError, updated_at=$updatedText)")
    }
    if ($newerJobFailure) {
        $reasons.Add("latest scheduled run failed after last heartbeat (succeeded=$jobSucceededDisplay, exit_code=$jobExitDisplay, finished_at=$jobFinishedText, heartbeat_updated_at=$updatedText)")
    }
    if ($RequireRunning) {
        if ($hbState -ne "running" -and $hbState -ne "error") {
            $reasons.Add("collector heartbeat state=$hbState$ctx (expected running)")
        }
        if ($null -eq $updatedUtc) {
            $reasons.Add("collector heartbeat has no valid updated_at_utc$ctx")
        } elseif ($ageSeconds -gt ($MaxAgeMinutes * 60)) {
            $reasons.Add(("last heartbeat updated {0} ago at {1}{2} (exceeds {3}m threshold)" -f $ageText, $updatedText, $ctx, $MaxAgeMinutes))
        }
    }

    if ($reasons.Count -gt 0) {
        $outState = if ($hbState -eq "error" -or $newerJobFailure) {
            "failed"
        } elseif ($hbState -ne "running") {
            "stopped"
        } else {
            "stale"
        }
        return [pscustomobject]@{
            JobName    = $jobName
            State      = $outState
            Alert      = "$jobName $($reasons -join '; ')."
            StatusLine = "STATUS: $jobName state=$outState collector_state=$hbState updated_at=$updatedText age=$ageText threshold=${MaxAgeMinutes}m$ctx"
        }
    }

    $outState = if ($RequireRunning) {
        "healthy"
    } elseif ($hbState -eq "running") {
        "off_window_ok"
    } else {
        "off_window_idle"
    }
    return [pscustomobject]@{
        JobName    = $jobName
        State      = $outState
        Alert      = $null
        StatusLine = "STATUS: $jobName state=$outState collector_state=$hbState updated_at=$updatedText age=$ageText threshold=${MaxAgeMinutes}m$ctx"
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

$LogsDir = Join-Path $ResolvedLakeRoot "_logs"
$StatusFilePath = Join-Path $LogsDir "job_status.json"
$CollectorHeartbeatPath = Join-Path $LogsDir "collector_heartbeat.json"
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

$requireIntakePresence = if ($AllowMissingIntakeJobs) {
    $false
} elseif ($PSBoundParameters.ContainsKey("RequireIntakeJobs")) {
    [bool]$RequireIntakeJobs
} else {
    $true
}
$monitoredJobs = @(
    (Get-StreamCollectorStatus -HeartbeatPath $CollectorHeartbeatPath -StatusMap $statusMap -NowUtc $NowUtc -MaxAgeMinutes $CollectorHeartbeatMaxAgeMinutes -RequireRunning $InGameWindow -Context "during active NFL game window"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_BronzeCompact" -MaxAge $CompactMaxAgeMinutes -Unit "m"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_DailyBackfillAndSync" -MaxAge $DailySyncMaxAgeHours -Unit "h"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_InjuryTrajectory" -MaxAge $InjuryTrajectoryMaxAgeHours -Unit "h" -RequirePresenceAndFreshness $requireIntakePresence -Context "for injury trajectory intake"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_GamedayInactives" -MaxAge $GamedayInactivesMaxAgeHours -Unit "h" -RequirePresenceAndFreshness $requireIntakePresence -Context "for gameday inactives intake"),
    (Get-MonitoredJobStatus -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_NwsWeather" -MaxAge $NwsWeatherMaxAgeHours -Unit "h" -RequirePresenceAndFreshness $requireIntakePresence -Context "for NOAA NWS weather intake")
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
