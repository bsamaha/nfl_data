function Resolve-NormalizedPath {
    param([Parameter(Mandatory = $true)][string]$PathText)
    return [System.IO.Path]::GetFullPath($PathText)
}

function Resolve-RepoRoot {
    param([string]$RepoRoot = "", [Parameter(Mandatory = $true)][string]$ScriptRoot)
    $raw = if (-not [string]::IsNullOrWhiteSpace($RepoRoot)) { $RepoRoot } else { Split-Path -Parent $ScriptRoot }
    return Resolve-NormalizedPath -PathText $raw
}

function Resolve-LakeRoot {
    param([string]$LakeRoot = "", [Parameter(Mandatory = $true)][string]$ResolvedRepoRoot)
    $raw = if (-not [string]::IsNullOrWhiteSpace($LakeRoot)) {
        $LakeRoot
    } elseif (-not [string]::IsNullOrWhiteSpace($env:NFL_LAKE_ROOT)) {
        $env:NFL_LAKE_ROOT
    } else {
        Join-Path (Split-Path -Parent $ResolvedRepoRoot) "nfl_data\data"
    }
    return Resolve-NormalizedPath -PathText $raw
}

function ConvertTo-EncodedPowerShell {
    param([Parameter(Mandatory = $true)][string]$ScriptText)
    return [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($ScriptText))
}

function Parse-UtcTimestamp {
    param([string]$Text)
    if ([string]::IsNullOrWhiteSpace($Text)) { return $null }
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
    if ($null -eq $Entry) { return $null }
    $props = $Entry.PSObject.Properties
    if ($null -ne $props['last_success_at_utc']) {
        $parsed = Parse-UtcTimestamp -Text ([string]$Entry.last_success_at_utc)
        if ($null -ne $parsed) { return $parsed }
    }
    $isSuccess = if ($null -ne $props['succeeded']) {
        [bool]$Entry.succeeded
    } elseif ($null -ne $props['exit_code']) {
        [int]$Entry.exit_code -eq 0
    } else {
        $false
    }
    if ($isSuccess -and $null -ne $props['finished_at_utc']) {
        return Parse-UtcTimestamp -Text ([string]$Entry.finished_at_utc)
    }
    return $null
}

function ConvertFrom-JsonToOrderedMap {
    param([Parameter(Mandatory = $true)][string]$JsonText)
    $map = [ordered]@{}
    $parsed = $JsonText | ConvertFrom-Json
    if ($null -ne $parsed) {
        foreach ($prop in $parsed.PSObject.Properties) {
            $map[$prop.Name] = $prop.Value
        }
    }
    return $map
}

function Write-SafeEventLog {
    param(
        [Parameter(Mandatory = $true)][string]$Message,
        [ValidateSet("Error", "Warning", "Information")][string]$EntryType = "Error",
        [int]$EventId = 1001
    )
    foreach ($sourceName in @("NFLData", "Application")) {
        try {
            if ($sourceName -eq "NFLData") {
                $exists = $false
                try { $exists = [System.Diagnostics.EventLog]::SourceExists($sourceName) } catch { $exists = $false }
                if (-not $exists) {
                    New-EventLog -LogName Application -Source $sourceName -ErrorAction Stop | Out-Null
                }
            }
            Write-EventLog -LogName Application -Source $sourceName -EntryType $EntryType -EventId $EventId -Message $Message -ErrorAction Stop | Out-Null
            return
        } catch {
            if ($sourceName -eq "Application") {
                [Console]::Error.WriteLine("WARN: Windows Event Log write skipped ($($_.Exception.Message))")
            }
        }
    }
}
