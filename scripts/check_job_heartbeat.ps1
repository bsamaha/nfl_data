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

if ($ActiveGameWindow -and $InactiveGameWindow) {
    throw "Specify at most one of -ActiveGameWindow or -InactiveGameWindow."
}

function Resolve-NormalizedPath {
    param([Parameter(Mandatory = $true)][string]$PathText)
    return [System.IO.Path]::GetFullPath($PathText)
}

function Write-SafeEventLog {
    param(
        [Parameter(Mandatory = $true)][string]$Message,
        [ValidateSet("Error", "Warning", "Information")][string]$EntryType = "Warning",
        [int]$EventId = 1002
    )
    $sourceName = "NFLData"
    $written = $false
    try {
        $exists = $false
        try {
            $exists = [System.Diagnostics.EventLog]::SourceExists($sourceName)
        } catch {
            $exists = $false
        }
        if (-not $exists) {
            try {
                New-EventLog -LogName Application -Source $sourceName -ErrorAction Stop | Out-Null
                $exists = $true
            } catch {
                $exists = $false
            }
        }
        if ($exists) {
            Write-EventLog -LogName Application -Source $sourceName -EntryType $EntryType -EventId $EventId -Message $Message -ErrorAction Stop | Out-Null
            $written = $true
        }
    } catch {
        $written = $false
    }
    if (-not $written) {
        try {
            Write-EventLog -LogName Application -Source "Application" -EntryType $EntryType -EventId $EventId -Message $Message -ErrorAction Stop | Out-Null
        } catch {
            [Console]::Error.WriteLine("WARN: Windows Event Log write skipped ($($_.Exception.Message))")
        }
    }
}

function Parse-UtcTimestamp {
    param([string]$Text)
    if ([string]::IsNullOrWhiteSpace($Text)) {
        return $null
    }
    try {
        return [DateTimeOffset]::Parse(
            $Text,
            [Globalization.CultureInfo]::InvariantCulture,
            [Globalization.DateTimeStyles]::AssumeUniversal
        ).UtcDateTime
    } catch {
        return $null
    }
}

function Get-LastSuccessUtc {
    param($Entry)
    if ($null -eq $Entry) {
        return $null
    }
    if ($null -ne $Entry.PSObject.Properties['last_success_at_utc']) {
        $parsed = Parse-UtcTimestamp -Text ([string]$Entry.last_success_at_utc)
        if ($null -ne $parsed) {
            return $parsed
        }
    }
    $hasSucceeded = $null -ne $Entry.PSObject.Properties['succeeded']
    $isSuccess = if ($hasSucceeded) {
        [bool]$Entry.succeeded
    } elseif ($null -ne $Entry.PSObject.Properties['exit_code']) {
        [int]$Entry.exit_code -eq 0
    } else {
        $false
    }
    if ($isSuccess -and $null -ne $Entry.PSObject.Properties['finished_at_utc']) {
        return Parse-UtcTimestamp -Text ([string]$Entry.finished_at_utc)
    }
    return $null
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
active = kickoff is not None and kickoff <= now_utc + timedelta(minutes=90)
print('ACTIVE' if active else 'INACTIVE')
"@
        $prevEap = $ErrorActionPreference
        $prevPythonPath = $env:PYTHONPATH
        $ErrorActionPreference = "Continue"
        try {
            $env:PYTHONPATH = $ResolvedRepoRoot
            $result = (& $pythonExe -c $pyCode $ResolvedLakeRoot $NowUtc.ToString("yyyy-MM-ddTHH:mm:ssZ") 2>$null | Select-Object -First 1)
            if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($result)) {
                return ($result.Trim() -eq "ACTIVE")
            }
        } finally {
            $ErrorActionPreference = $prevEap
            if ($null -eq $prevPythonPath) {
                Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue
            } else {
                $env:PYTHONPATH = $prevPythonPath
            }
        }
    }

    $centralTz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Central Standard Time")
    $centralNow = [System.TimeZoneInfo]::ConvertTimeFromUtc($NowUtc, $centralTz)
    if ($centralNow.Month -notin @(9, 10, 11, 12, 1, 2)) {
        return $false
    }
    $minutesOfDay = ($centralNow.Hour * 60) + $centralNow.Minute
    switch ($centralNow.DayOfWeek) {
        ([System.DayOfWeek]::Sunday) { return ($minutesOfDay -ge (11 * 60 + 30)) -and ($minutesOfDay -le (23 * 60 + 30)) }
        ([System.DayOfWeek]::Thursday) { return ($minutesOfDay -ge (18 * 60 + 30)) -and ($minutesOfDay -le (23 * 60 + 30)) }
        ([System.DayOfWeek]::Monday) { return ($minutesOfDay -ge (18 * 60 + 30)) -and ($minutesOfDay -le (23 * 60 + 30)) }
        default { return $false }
    }
}

$ResolvedRepoRoot = if (-not [string]::IsNullOrWhiteSpace($RepoRoot)) {
    Resolve-NormalizedPath -PathText $RepoRoot
} else {
    Resolve-NormalizedPath -PathText (Split-Path -Parent $PSScriptRoot)
}

$ResolvedLakeRoot = if (-not [string]::IsNullOrWhiteSpace($LakeRoot)) {
    Resolve-NormalizedPath -PathText $LakeRoot
} elseif (-not [string]::IsNullOrWhiteSpace($env:NFL_LAKE_ROOT)) {
    Resolve-NormalizedPath -PathText $env:NFL_LAKE_ROOT
} else {
    Resolve-NormalizedPath -PathText (Join-Path (Split-Path -Parent $ResolvedRepoRoot) "nfl_data\data")
}

$NowUtc = if (-not [string]::IsNullOrWhiteSpace($AsOfUtc)) {
    $parsedNow = Parse-UtcTimestamp -Text $AsOfUtc
    if ($null -eq $parsedNow) {
        throw "Invalid -AsOfUtc timestamp: '$AsOfUtc'"
    }
    $parsedNow
} else {
    [DateTime]::UtcNow
}

$InGameWindow = if ($ActiveGameWindow) {
    $true
} elseif ($InactiveGameWindow) {
    $false
} else {
    Test-ActiveNflGameWindow -ResolvedRepoRoot $ResolvedRepoRoot -ResolvedLakeRoot $ResolvedLakeRoot -NowUtc $NowUtc
}

$StatusFilePath = Join-Path (Join-Path $ResolvedLakeRoot "_logs") "job_status.json"
$alerts = New-Object System.Collections.Generic.List[string]
$statusMap = @{}

if (-not (Test-Path -LiteralPath $StatusFilePath)) {
    $alerts.Add("Missing job status file '$StatusFilePath' (no scheduled job runs recorded).")
} else {
    $rawText = [System.IO.File]::ReadAllText($StatusFilePath, [System.Text.Encoding]::UTF8)
    if ([string]::IsNullOrWhiteSpace($rawText)) {
        $alerts.Add("Job status file '$StatusFilePath' is empty.")
    } else {
        try {
            $parsed = $rawText | ConvertFrom-Json
            if ($null -ne $parsed) {
                foreach ($prop in $parsed.PSObject.Properties) {
                    $statusMap[$prop.Name] = $prop.Value
                }
            }
        } catch {
            $alerts.Add("Unreadable job status file '$StatusFilePath': $($_.Exception.Message)")
        }
    }
}

$dailyJob = "NFLData_DailyBackfillAndSync"
if (-not $statusMap.ContainsKey($dailyJob)) {
    $alerts.Add("$dailyJob has no recorded run in job_status.json (threshold: ${DailySyncMaxAgeHours}h).")
} else {
    $dailyEntry = $statusMap[$dailyJob]
    $dailySuccess = Get-LastSuccessUtc -Entry $dailyEntry
    if ($null -eq $dailySuccess) {
        $alerts.Add("$dailyJob has no recorded successful run (last exit_code=$($dailyEntry.exit_code)).")
    } else {
        $dailyAgeHours = ($NowUtc - $dailySuccess).TotalHours
        if ($dailyAgeHours -gt $DailySyncMaxAgeHours) {
            $alerts.Add(("{0} last succeeded {1:F1}h ago at {2} (exceeds {3}h threshold)." -f $dailyJob, $dailyAgeHours, $dailySuccess.ToString("yyyy-MM-ddTHH:mm:ssZ"), $DailySyncMaxAgeHours))
        }
    }
}

$captureJob = "NFLData_BronzeCapture"
if ($InGameWindow) {
    if (-not $statusMap.ContainsKey($captureJob)) {
        $alerts.Add("$captureJob has no recorded run during active NFL game window (threshold: ${CaptureMaxAgeMinutes}m).")
    } else {
        $captureEntry = $statusMap[$captureJob]
        $captureSuccess = Get-LastSuccessUtc -Entry $captureEntry
        if ($null -eq $captureSuccess) {
            $alerts.Add("$captureJob has no recorded successful run during active NFL game window (last exit_code=$($captureEntry.exit_code)).")
        } else {
            $captureAgeMinutes = ($NowUtc - $captureSuccess).TotalMinutes
            if ($captureAgeMinutes -gt $CaptureMaxAgeMinutes) {
                $alerts.Add(("{0} last succeeded {1:F1}m ago at {2} during active NFL game window (exceeds {3}m threshold)." -f $captureJob, $captureAgeMinutes, $captureSuccess.ToString("yyyy-MM-ddTHH:mm:ssZ"), $CaptureMaxAgeMinutes))
            }
        }
    }
}

if ($alerts.Count -gt 0) {
    foreach ($alert in $alerts) {
        [Console]::Error.WriteLine("ALERT: $alert")
    }
    $joined = $alerts -join " | "
    Write-SafeEventLog -Message "NFLData heartbeat check failed: $joined" -EntryType "Warning" -EventId 1002
    exit 1
}

$windowLabel = if ($InGameWindow) { "active_game_window" } else { "off_window" }
Write-Output ("OK: scheduled job heartbeats healthy ({0}, checked_at={1})" -f $windowLabel, $NowUtc.ToString("yyyy-MM-ddTHH:mm:ssZ"))
exit 0
