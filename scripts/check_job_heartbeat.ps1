[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$LakeRoot = "",
    [int]$CaptureMaxAgeMinutes = 30,
    [int]$DailySyncMaxAgeHours = 26,
    [switch]$ActiveGameWindow,
    [switch]$InactiveGameWindow,
    [string]$AsOfUtc = ""
)

$ErrorActionPreference = "Stop"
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

function Get-JobFreshnessAlert {
    param(
        [AllowEmptyCollection()][System.Collections.IDictionary]$StatusMap,
        [Parameter(Mandatory = $true)][DateTime]$NowUtc,
        [Parameter(Mandatory = $true)][string]$JobName,
        [Parameter(Mandatory = $true)][int]$MaxAge,
        [Parameter(Mandatory = $true)][ValidateSet("h", "m")][string]$Unit,
        [string]$Context = ""
    )
    $ctx = if ($Context) { " $Context" } else { "" }
    if ($null -eq $StatusMap -or -not $StatusMap.Contains($JobName)) {
        return "$JobName has no recorded run$ctx (threshold: ${MaxAge}${Unit})."
    }
    $entry = $StatusMap[$JobName]
    $lastSuccess = Get-LastSuccessUtc -Entry $entry
    if ($null -eq $lastSuccess) {
        return "$JobName has no recorded successful run$ctx (last exit_code=$($entry.exit_code))."
    }
    $age = if ($Unit -eq "h") { ($NowUtc - $lastSuccess).TotalHours } else { ($NowUtc - $lastSuccess).TotalMinutes }
    if ($age -gt $MaxAge) {
        return ("{0} last succeeded {1:F1}{2} ago at {3}{4} (exceeds {5}{2} threshold)." -f $JobName, $age, $Unit, $lastSuccess.ToString("yyyy-MM-ddTHH:mm:ssZ"), $ctx, $MaxAge)
    }
    return $null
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

$dailyAlert = Get-JobFreshnessAlert -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_DailyBackfillAndSync" -MaxAge $DailySyncMaxAgeHours -Unit "h"
if ($null -ne $dailyAlert) { $alerts.Add($dailyAlert) }
if ($InGameWindow) {
    $capAlert = Get-JobFreshnessAlert -StatusMap $statusMap -NowUtc $NowUtc -JobName "NFLData_BronzeCapture" -MaxAge $CaptureMaxAgeMinutes -Unit "m" -Context "during active NFL game window"
    if ($null -ne $capAlert) { $alerts.Add($capAlert) }
}

if ($alerts.Count -gt 0) {
    foreach ($alert in $alerts) { [Console]::Error.WriteLine("ALERT: $alert") }
    Write-SafeEventLog -Message "NFLData heartbeat check failed: $($alerts -join ' | ')" -EntryType "Warning" -EventId 1002
    exit 1
}

$windowLabel = if ($InGameWindow) { "active_game_window" } else { "off_window" }
Write-Output ("OK: scheduled job heartbeats healthy ({0}, checked_at={1})" -f $windowLabel, $NowUtc.ToString("yyyy-MM-ddTHH:mm:ssZ"))
exit 0
