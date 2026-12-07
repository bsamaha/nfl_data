[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]$JobName,

    [string]$Command = "",

    [string[]]$Arguments = @(),

    [string]$InlineScript = "",

    [string]$EncodedScript = "",

    [string]$RepoRoot = "",

    [string]$LakeRoot = "",

    [string[]]$AllowedExitCodes = @("0")
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

function Resolve-NormalizedPath {
    param([Parameter(Mandatory = $true)][string]$PathText)
    return [System.IO.Path]::GetFullPath($PathText)
}

function Get-GitCheckoutRef {
    param([Parameter(Mandatory = $true)][string]$WorkingDir)
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $shaLines = @(& git -c safe.directory=* -C $WorkingDir rev-parse --short HEAD 2>$null)
        if ($LASTEXITCODE -ne 0 -or $shaLines.Count -eq 0 -or [string]::IsNullOrWhiteSpace([string]$shaLines[0])) {
            return "unknown"
        }
        $sha = ([string]$shaLines[0]).Trim()
        $tagLines = @(& git -c safe.directory=* -C $WorkingDir describe --tags --exact-match HEAD 2>$null)
        if ($LASTEXITCODE -eq 0 -and $tagLines.Count -gt 0 -and -not [string]::IsNullOrWhiteSpace([string]$tagLines[0])) {
            return "$(([string]$tagLines[0]).Trim())@$sha"
        }
        $branchLines = @(& git -c safe.directory=* -C $WorkingDir rev-parse --abbrev-ref HEAD 2>$null)
        if ($LASTEXITCODE -eq 0 -and $branchLines.Count -gt 0 -and -not [string]::IsNullOrWhiteSpace([string]$branchLines[0])) {
            $branch = ([string]$branchLines[0]).Trim()
            if ($branch -ne "HEAD") {
                return "$branch@$sha"
            }
        }
        return $sha
    } catch {
        return "unknown"
    } finally {
        $ErrorActionPreference = $prevEap
    }
}

function Write-SafeEventLog {
    param(
        [Parameter(Mandatory = $true)][string]$Message,
        [ValidateSet("Error", "Warning", "Information")][string]$EntryType = "Error",
        [int]$EventId = 1001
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
            $written = $true
        } catch {
            [Console]::Error.WriteLine("WARN: Windows Event Log write skipped ($($_.Exception.Message))")
        }
    }
}

function Move-FileWithRetry {
    param(
        [Parameter(Mandatory = $true)][string]$SourcePath,
        [Parameter(Mandatory = $true)][string]$DestinationPath
    )
    $delaysMs = @(100, 300, 800)
    for ($i = 0; $i -lt $delaysMs.Count; $i++) {
        try {
            Move-Item -LiteralPath $SourcePath -Destination $DestinationPath -Force -ErrorAction Stop
            return
        } catch {
            Start-Sleep -Milliseconds $delaysMs[$i]
        }
    }
    Move-Item -LiteralPath $SourcePath -Destination $DestinationPath -Force -ErrorAction Stop
}

function Get-StatusMutexName {
    param([Parameter(Mandatory = $true)][string]$StatusFilePath)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($StatusFilePath.ToLowerInvariant())
        $hashBytes = $sha.ComputeHash($bytes)
        $hex = ([BitConverter]::ToString($hashBytes) -replace '-', '').Substring(0, 24)
        return "Local\NFLDataJobStatus_$hex"
    } finally {
        $sha.Dispose()
    }
}

function Update-JobStatusJson {
    param(
        [Parameter(Mandatory = $true)][string]$StatusFilePath,
        [Parameter(Mandatory = $true)][string]$JobName,
        [Parameter(Mandatory = $true)][System.Collections.IDictionary]$Entry
    )
    $mutexName = Get-StatusMutexName -StatusFilePath $StatusFilePath
    $mutex = New-Object System.Threading.Mutex($false, $mutexName)
    $acquired = $false
    try {
        try {
            $acquired = $mutex.WaitOne([TimeSpan]::FromSeconds(15))
        } catch [System.Threading.AbandonedMutexException] {
            $acquired = $true
        }
        if (-not $acquired) {
            throw "Timed out waiting for job_status.json mutex '$mutexName'"
        }

        $statusDir = Split-Path -Parent $StatusFilePath
        if (-not (Test-Path -LiteralPath $statusDir)) {
            New-Item -ItemType Directory -Force -Path $statusDir | Out-Null
        }

        $statusMap = [ordered]@{}
        if (Test-Path -LiteralPath $StatusFilePath) {
            $rawText = [System.IO.File]::ReadAllText($StatusFilePath, [System.Text.Encoding]::UTF8)
            if (-not [string]::IsNullOrWhiteSpace($rawText)) {
                try {
                    $parsed = $rawText | ConvertFrom-Json
                    if ($null -ne $parsed) {
                        foreach ($prop in $parsed.PSObject.Properties) {
                            $statusMap[$prop.Name] = $prop.Value
                        }
                    }
                } catch {
                    [Console]::Error.WriteLine("WARN: Resetting unreadable job_status.json ($($_.Exception.Message))")
                }
            }
        }

        $prevLastSuccess = $null
        if ($statusMap.Contains($JobName)) {
            $prev = $statusMap[$JobName]
            if ($null -ne $prev) {
                $hasLastSuccess = $null -ne $prev.PSObject.Properties['last_success_at_utc']
                if ($hasLastSuccess -and -not [string]::IsNullOrWhiteSpace([string]$prev.last_success_at_utc)) {
                    $prevLastSuccess = [string]$prev.last_success_at_utc
                } elseif (
                    $null -ne $prev.PSObject.Properties['exit_code'] -and
                    [int]$prev.exit_code -eq 0 -and
                    $null -ne $prev.PSObject.Properties['finished_at_utc'] -and
                    -not [string]::IsNullOrWhiteSpace([string]$prev.finished_at_utc)
                ) {
                    $prevLastSuccess = [string]$prev.finished_at_utc
                }
            }
        }

        if ($Entry['succeeded']) {
            $Entry['last_success_at_utc'] = $Entry['finished_at_utc']
        } else {
            $Entry['last_success_at_utc'] = $prevLastSuccess
        }

        $statusMap[$JobName] = $Entry
        $jsonText = ($statusMap | ConvertTo-Json -Depth 6) + [Environment]::NewLine

        $tempPath = "$StatusFilePath.tmp.$PID.$([Guid]::NewGuid().ToString('N'))"
        $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        try {
            [System.IO.File]::WriteAllText($tempPath, $jsonText, $utf8NoBom)
            Move-FileWithRetry -SourcePath $tempPath -DestinationPath $StatusFilePath
        } finally {
            if (Test-Path -LiteralPath $tempPath) {
                Remove-Item -LiteralPath $tempPath -Force -ErrorAction SilentlyContinue
            }
        }
    } finally {
        if ($acquired) {
            try { $mutex.ReleaseMutex() } catch {}
        }
        $mutex.Dispose()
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

$ResolvedAllowedExitCodes = New-Object System.Collections.Generic.List[int]
foreach ($item in $AllowedExitCodes) {
    foreach ($part in ([string]$item).Split(",")) {
        $trimmed = $part.Trim()
        if (-not [string]::IsNullOrWhiteSpace($trimmed)) {
            $ResolvedAllowedExitCodes.Add([int]$trimmed)
        }
    }
}
if ($ResolvedAllowedExitCodes.Count -eq 0) {
    $ResolvedAllowedExitCodes.Add(0)
}

$executionModes = 0
if (-not [string]::IsNullOrWhiteSpace($Command)) { $executionModes++ }
if (-not [string]::IsNullOrWhiteSpace($InlineScript)) { $executionModes++ }
if (-not [string]::IsNullOrWhiteSpace($EncodedScript)) { $executionModes++ }
if ($executionModes -ne 1) {
    throw "Specify exactly one of -Command, -InlineScript, or -EncodedScript."
}

$SafeJobName = ($JobName -replace '[^A-Za-z0-9._-]', '_')
$StartedUtc = [DateTime]::UtcNow
$StartedAtUtc = $StartedUtc.ToString("yyyy-MM-ddTHH:mm:ssZ")
$DatePart = $StartedUtc.ToString("yyyy-MM-dd")

$LogsRoot = Join-Path $ResolvedLakeRoot "_logs"
$JobLogDir = Join-Path $LogsRoot $SafeJobName
if (-not (Test-Path -LiteralPath $JobLogDir)) {
    New-Item -ItemType Directory -Force -Path $JobLogDir | Out-Null
}
$LogFilePath = Join-Path $JobLogDir "$DatePart.log"
$StatusFilePath = Join-Path $LogsRoot "job_status.json"
$CheckoutRef = Get-GitCheckoutRef -WorkingDir $ResolvedRepoRoot

function Format-WindowsArgument {
    param([Parameter(Mandatory = $true)][AllowEmptyString()][string]$Arg)
    if ($Arg.Length -eq 0) {
        return '""'
    }
    if ($Arg -notmatch '[\s"]') {
        return $Arg
    }
    $escaped = [regex]::Replace($Arg, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}

function Invoke-ProcessStreaming {
    param(
        [Parameter(Mandatory = $true)][string]$FileName,
        [Parameter(Mandatory = $true)][AllowEmptyString()][string]$ArgumentsText,
        [Parameter(Mandatory = $true)][string]$WorkingDirectory,
        [Parameter(Mandatory = $true)][System.IO.StreamWriter]$LogWriter
    )
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $FileName
    $psi.Arguments = $ArgumentsText
    $psi.WorkingDirectory = $WorkingDirectory
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    try {
        [void]$proc.Start()
        $outTask = $proc.StandardOutput.ReadToEndAsync()
        $errTask = $proc.StandardError.ReadToEndAsync()
        $proc.WaitForExit()
        $outText = $outTask.GetAwaiter().GetResult()
        $errText = $errTask.GetAwaiter().GetResult()

        if (-not [string]::IsNullOrEmpty($outText)) {
            $outNormalized = $outText.Replace("`r`n", "`n").TrimEnd("`n")
            foreach ($line in $outNormalized.Split("`n")) {
                $LogWriter.WriteLine($line)
                [Console]::Out.WriteLine($line)
            }
        }
        if (-not [string]::IsNullOrEmpty($errText)) {
            $errNormalized = $errText.Replace("`r`n", "`n").TrimEnd("`n")
            foreach ($line in $errNormalized.Split("`n")) {
                $LogWriter.WriteLine($line)
                [Console]::Error.WriteLine($line)
            }
        }
        return [int]$proc.ExitCode
    } finally {
        $proc.Dispose()
    }
}

$hadPrevLakeEnv = Test-Path Env:NFL_LAKE_ROOT
$prevLakeEnv = $env:NFL_LAKE_ROOT
$rawExitCode = 1
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$logWriter = New-Object System.IO.StreamWriter($LogFilePath, $true, $utf8NoBom)
$logWriter.AutoFlush = $true

Push-Location -LiteralPath $ResolvedRepoRoot
try {
    $env:NFL_LAKE_ROOT = $ResolvedLakeRoot
    $logWriter.WriteLine("=== [$StartedAtUtc] START $JobName (ref=$CheckoutRef, lake=$ResolvedLakeRoot) ===")

    try {
        if (-not [string]::IsNullOrWhiteSpace($EncodedScript)) {
            $rawExitCode = Invoke-ProcessStreaming `
                -FileName "powershell.exe" `
                -ArgumentsText "-NoProfile -NonInteractive -ExecutionPolicy Bypass -OutputFormat Text -EncodedCommand $EncodedScript" `
                -WorkingDirectory $ResolvedRepoRoot `
                -LogWriter $logWriter
        } elseif (-not [string]::IsNullOrWhiteSpace($InlineScript)) {
            $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($InlineScript))
            $rawExitCode = Invoke-ProcessStreaming `
                -FileName "powershell.exe" `
                -ArgumentsText "-NoProfile -NonInteractive -ExecutionPolicy Bypass -OutputFormat Text -EncodedCommand $encoded" `
                -WorkingDirectory $ResolvedRepoRoot `
                -LogWriter $logWriter
        } else {
            $argText = (@($Arguments | ForEach-Object { Format-WindowsArgument -Arg $_ }) -join " ")
            $rawExitCode = Invoke-ProcessStreaming `
                -FileName $Command `
                -ArgumentsText $argText `
                -WorkingDirectory $ResolvedRepoRoot `
                -LogWriter $logWriter
        }
    } catch {
        $errLine = "ERROR: Failed running '$JobName': $($_.Exception.Message)"
        $logWriter.WriteLine($errLine)
        [Console]::Error.WriteLine($errLine)
        $rawExitCode = 1
    }

    $FinishedUtc = [DateTime]::UtcNow
    $FinishedAtUtc = $FinishedUtc.ToString("yyyy-MM-ddTHH:mm:ssZ")
    $DurationSeconds = [Math]::Round(($FinishedUtc - $StartedUtc).TotalSeconds, 3)
    $logWriter.WriteLine("=== [$FinishedAtUtc] END $JobName exit_code=$rawExitCode duration=${DurationSeconds}s ===")
} finally {
    $logWriter.Dispose()
    Pop-Location
    if ($hadPrevLakeEnv) {
        $env:NFL_LAKE_ROOT = $prevLakeEnv
    } else {
        Remove-Item Env:NFL_LAKE_ROOT -ErrorAction SilentlyContinue
    }
}

$Succeeded = ($ResolvedAllowedExitCodes -contains $rawExitCode)
$StatusEntry = [ordered]@{
    job_name         = $JobName
    started_at_utc   = $StartedAtUtc
    finished_at_utc  = $FinishedAtUtc
    duration_seconds = $DurationSeconds
    exit_code        = $rawExitCode
    succeeded        = $Succeeded
    log_path         = $LogFilePath
    checkout_ref     = $CheckoutRef
}

Update-JobStatusJson -StatusFilePath $StatusFilePath -JobName $JobName -Entry $StatusEntry

if (-not $Succeeded) {
    $alertMsg = "ALERT: Scheduled job '$JobName' failed with exit code $rawExitCode (ref=$CheckoutRef, log=$LogFilePath)"
    [Console]::Error.WriteLine($alertMsg)
    Write-SafeEventLog -Message $alertMsg -EntryType "Error" -EventId 1001
    if ($rawExitCode -ne 0) {
        exit $rawExitCode
    }
    exit 1
}

exit 0
