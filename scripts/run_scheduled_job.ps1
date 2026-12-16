[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][ValidateNotNullOrEmpty()][string]$JobName,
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
. (Join-Path $PSScriptRoot "_job_common.ps1")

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
            if ($branch -ne "HEAD") { return "$branch@$sha" }
        }
        return $sha
    } catch {
        return "unknown"
    } finally {
        $ErrorActionPreference = $prevEap
    }
}

function Move-FileWithRetry {
    param([Parameter(Mandatory = $true)][string]$SourcePath, [Parameter(Mandatory = $true)][string]$DestinationPath)
    foreach ($delayMs in @(100, 300, 800)) {
        try {
            Move-Item -LiteralPath $SourcePath -Destination $DestinationPath -Force -ErrorAction Stop
            return
        } catch {
            Start-Sleep -Milliseconds $delayMs
        }
    }
    Move-Item -LiteralPath $SourcePath -Destination $DestinationPath -Force -ErrorAction Stop
}

function Get-StatusMutexName {
    param([Parameter(Mandatory = $true)][string]$StatusFilePath)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hashBytes = $sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($StatusFilePath.ToLowerInvariant()))
        return "Local\NFLDataJobStatus_$(([BitConverter]::ToString($hashBytes) -replace '-', '').Substring(0, 24))"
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
        try { $acquired = $mutex.WaitOne([TimeSpan]::FromSeconds(15)) } catch [System.Threading.AbandonedMutexException] { $acquired = $true }
        if (-not $acquired) { throw "Timed out waiting for job_status.json mutex '$mutexName'" }

        $statusDir = Split-Path -Parent $StatusFilePath
        if (-not (Test-Path -LiteralPath $statusDir)) { New-Item -ItemType Directory -Force -Path $statusDir | Out-Null }

        $statusMap = [ordered]@{}
        if (Test-Path -LiteralPath $StatusFilePath) {
            $rawText = [System.IO.File]::ReadAllText($StatusFilePath, [Text.Encoding]::UTF8)
            if (-not [string]::IsNullOrWhiteSpace($rawText)) {
                try {
                    $statusMap = ConvertFrom-JsonToOrderedMap -JsonText $rawText
                } catch {
                    [Console]::Error.WriteLine("WARN: Resetting unreadable job_status.json ($($_.Exception.Message))")
                }
            }
        }

        $prevSuccessUtc = if ($statusMap.Contains($JobName)) { Get-LastSuccessUtc -Entry $statusMap[$JobName] } else { $null }
        $Entry['last_success_at_utc'] = if ($Entry['succeeded']) {
            $Entry['finished_at_utc']
        } elseif ($null -ne $prevSuccessUtc) {
            $prevSuccessUtc.ToString("yyyy-MM-ddTHH:mm:ssZ")
        } else {
            $null
        }
        $statusMap[$JobName] = $Entry

        $tempPath = "$StatusFilePath.tmp.$PID.$([Guid]::NewGuid().ToString('N'))"
        $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        try {
            [System.IO.File]::WriteAllText($tempPath, ($statusMap | ConvertTo-Json -Depth 6) + [Environment]::NewLine, $utf8NoBom)
            Move-FileWithRetry -SourcePath $tempPath -DestinationPath $StatusFilePath
        } finally {
            if (Test-Path -LiteralPath $tempPath) { Remove-Item -LiteralPath $tempPath -Force -ErrorAction SilentlyContinue }
        }
    } finally {
        if ($acquired) { try { $mutex.ReleaseMutex() } catch {} }
        $mutex.Dispose()
    }
}

function Format-WindowsArgument {
    param([Parameter(Mandatory = $true)][AllowEmptyString()][string]$Arg)
    if ($Arg.Length -eq 0) { return '""' }
    if ($Arg -notmatch '[\s"]') { return $Arg }
    $escaped = [regex]::Replace([regex]::Replace($Arg, '(\\*)"', '$1$1\"'), '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}

function Write-StreamToLogAndConsole {
    param([string]$Text, [System.IO.StreamWriter]$LogWriter, [System.IO.TextWriter]$ConsoleWriter)
    if ([string]::IsNullOrEmpty($Text)) { return }
    foreach ($line in $Text.Replace("`r`n", "`n").TrimEnd("`n").Split("`n")) {
        $LogWriter.WriteLine($line)
        $ConsoleWriter.WriteLine($line)
    }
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
    $queue = New-Object "System.Collections.Concurrent.ConcurrentQueue[psobject]"
    $signal = New-Object System.Threading.AutoResetEvent($false)
    $outEventName = "NFLDataOut_$([Guid]::NewGuid().ToString('N'))"
    $errEventName = "NFLDataErr_$([Guid]::NewGuid().ToString('N'))"
    $outSub = $null
    $errSub = $null
    $state = [pscustomobject]@{ Queue = $queue; Signal = $signal }
    try {
        $outSub = Register-ObjectEvent -InputObject $proc -EventName OutputDataReceived -SourceIdentifier $outEventName -MessageData $state -Action {
            $Event.MessageData.Queue.Enqueue([pscustomobject]@{ Stream = "out"; Data = $EventArgs.Data })
            [void]$Event.MessageData.Signal.Set()
        }
        $errSub = Register-ObjectEvent -InputObject $proc -EventName ErrorDataReceived -SourceIdentifier $errEventName -MessageData $state -Action {
            $Event.MessageData.Queue.Enqueue([pscustomobject]@{ Stream = "err"; Data = $EventArgs.Data })
            [void]$Event.MessageData.Signal.Set()
        }
        [void]$proc.Start()
        $proc.BeginOutputReadLine()
        $proc.BeginErrorReadLine()

        $outDone = $false
        $errDone = $false
        $clixmlBuffer = $null
        $emitErrText = {
            param([string]$Text)
            $cleaned = Remove-ClixmlNoise -Text $Text
            Write-StreamToLogAndConsole -Text $cleaned -LogWriter $LogWriter -ConsoleWriter ([Console]::Error)
        }

        while (-not ($outDone -and $errDone)) {
            $item = $null
            if ($queue.TryDequeue([ref]$item)) {
                if ($item.Stream -eq "out") {
                    if ($null -eq $item.Data) {
                        $outDone = $true
                    } else {
                        $LogWriter.WriteLine($item.Data)
                        [Console]::Out.WriteLine($item.Data)
                    }
                } else {
                    if ($null -eq $item.Data) {
                        $errDone = $true
                        if ($null -ne $clixmlBuffer) {
                            & $emitErrText ($clixmlBuffer.ToString())
                            $clixmlBuffer = $null
                        }
                    } else {
                        $line = [string]$item.Data
                        if ($null -ne $clixmlBuffer) {
                            [void]$clixmlBuffer.AppendLine($line)
                            if ($line -match '</Objs>\s*$') {
                                & $emitErrText ($clixmlBuffer.ToString())
                                $clixmlBuffer = $null
                            }
                        } elseif ($line -match '^\s*#<\s*CLIXML\s*$|^\s*<Objs\b') {
                            $clixmlBuffer = New-Object System.Text.StringBuilder
                            [void]$clixmlBuffer.AppendLine($line)
                            if ($line -match '</Objs>\s*$') {
                                & $emitErrText ($clixmlBuffer.ToString())
                                $clixmlBuffer = $null
                            }
                        } else {
                            & $emitErrText $line
                        }
                    }
                }
            } else {
                [void]$signal.WaitOne(50)
            }
        }
        $proc.WaitForExit()
        return [int]$proc.ExitCode
    } finally {
        if ($null -ne $outSub) { Unregister-Event -SourceIdentifier $outEventName -Force -ErrorAction SilentlyContinue }
        if ($null -ne $errSub) { Unregister-Event -SourceIdentifier $errEventName -Force -ErrorAction SilentlyContinue }
        $signal.Dispose()
        $proc.Dispose()
    }
}

$ResolvedRepoRoot = Resolve-RepoRoot -RepoRoot $RepoRoot -ScriptRoot $PSScriptRoot
$ResolvedLakeRoot = Resolve-LakeRoot -LakeRoot $LakeRoot -ResolvedRepoRoot $ResolvedRepoRoot

$ResolvedAllowedExitCodes = New-Object System.Collections.Generic.List[int]
foreach ($item in $AllowedExitCodes) {
    foreach ($part in ([string]$item).Split(",")) {
        if (-not [string]::IsNullOrWhiteSpace($part)) { $ResolvedAllowedExitCodes.Add([int]$part.Trim()) }
    }
}
if ($ResolvedAllowedExitCodes.Count -eq 0) { $ResolvedAllowedExitCodes.Add(0) }

$executionModes = @($Command, $InlineScript, $EncodedScript) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
if ($executionModes.Count -ne 1) { throw "Specify exactly one of -Command, -InlineScript, or -EncodedScript." }

$SafeJobName = ($JobName -replace '[^A-Za-z0-9._-]', '_')
$StartedUtc = [DateTime]::UtcNow
$StartedAtUtc = $StartedUtc.ToString("yyyy-MM-ddTHH:mm:ssZ")
$LogsRoot = Join-Path $ResolvedLakeRoot "_logs"
$JobLogDir = Join-Path $LogsRoot $SafeJobName
if (-not (Test-Path -LiteralPath $JobLogDir)) { New-Item -ItemType Directory -Force -Path $JobLogDir | Out-Null }
$LogFilePath = Join-Path $JobLogDir "$($StartedUtc.ToString('yyyy-MM-dd')).log"
$StatusFilePath = Join-Path $LogsRoot "job_status.json"
$CheckoutRef = Get-GitCheckoutRef -WorkingDir $ResolvedRepoRoot

$hadPrevLakeEnv = Test-Path Env:NFL_LAKE_ROOT
$prevLakeEnv = $env:NFL_LAKE_ROOT
$hadPrevWatchdogEnv = Test-Path Env:NFL_LAKE_STREAM_WATCHDOG
$prevWatchdogEnv = $env:NFL_LAKE_STREAM_WATCHDOG
$rawExitCode = 1
$logWriter = New-Object System.IO.StreamWriter($LogFilePath, $true, (New-Object System.Text.UTF8Encoding($false)))
$logWriter.AutoFlush = $true

Push-Location -LiteralPath $ResolvedRepoRoot
try {
    $env:NFL_LAKE_ROOT = $ResolvedLakeRoot
    if ($JobName -eq "NFLData_StreamCollector") {
        $env:NFL_LAKE_STREAM_WATCHDOG = "1"
    } else {
        Remove-Item Env:NFL_LAKE_STREAM_WATCHDOG -ErrorAction SilentlyContinue
    }
    $logWriter.WriteLine("=== [$StartedAtUtc] START $JobName (ref=$CheckoutRef, lake=$ResolvedLakeRoot) ===")
    try {
        if (-not [string]::IsNullOrWhiteSpace($Command)) {
            $execFile = $Command
            $execArgs = (@($Arguments | ForEach-Object { Format-WindowsArgument -Arg $_ }) -join " ")
        } else {
            $childScript = if (-not [string]::IsNullOrWhiteSpace($EncodedScript)) {
                ConvertFrom-EncodedPowerShell -EncodedScript $EncodedScript
            } else {
                $InlineScript
            }
            $encoded = ConvertTo-EncodedPowerShell -ScriptText (Add-SilentProgressPreference -ScriptText $childScript)
            $execFile = "powershell.exe"
            $execArgs = "-NoProfile -NonInteractive -ExecutionPolicy Bypass -OutputFormat Text -EncodedCommand $encoded"
        }
        $rawExitCode = Invoke-ProcessStreaming -FileName $execFile -ArgumentsText $execArgs -WorkingDirectory $ResolvedRepoRoot -LogWriter $logWriter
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
    if ($hadPrevLakeEnv) { $env:NFL_LAKE_ROOT = $prevLakeEnv } else { Remove-Item Env:NFL_LAKE_ROOT -ErrorAction SilentlyContinue }
    if ($hadPrevWatchdogEnv) { $env:NFL_LAKE_STREAM_WATCHDOG = $prevWatchdogEnv } else { Remove-Item Env:NFL_LAKE_STREAM_WATCHDOG -ErrorAction SilentlyContinue }
}

$Succeeded = ($ResolvedAllowedExitCodes -contains $rawExitCode)
Update-JobStatusJson -StatusFilePath $StatusFilePath -JobName $JobName -Entry ([ordered]@{
    job_name         = $JobName
    started_at_utc   = $StartedAtUtc
    finished_at_utc  = $FinishedAtUtc
    duration_seconds = $DurationSeconds
    exit_code        = $rawExitCode
    succeeded        = $Succeeded
    log_path         = $LogFilePath
    checkout_ref     = $CheckoutRef
})

if (-not $Succeeded) {
    $alertMsg = "ALERT: Scheduled job '$JobName' failed with exit code $rawExitCode (ref=$CheckoutRef, log=$LogFilePath)"
    [Console]::Error.WriteLine($alertMsg)
    Write-SafeEventLog -Message $alertMsg -EntryType "Error" -EventId 1001
    if ($rawExitCode -ne 0) { exit $rawExitCode }
    exit 1
}
exit 0
