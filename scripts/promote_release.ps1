<#
.SYNOPSIS
Moves the release checkout, which the scheduled jobs run from, forward to master once the checks pass.

.DESCRIPTION
The commit at the tip of master when the script starts is the candidate. It is checked out on its own under
-ScratchRoot, so a merge to master during the run changes nothing that is being checked. Every check is one
PowerShell command run in that checkout with NFL_LAKE_ROOT set to a scratch copy of the live lake. The first
check that fails stops the run and leaves the release checkout where it was; the scratch folder is kept so the
failure can be looked at. When all pass, the scheduled jobs are paused, the release checkout is fast-forwarded
to the candidate, -AfterPromote runs there, and the jobs are switched back on.

Exit code 0 means promoted or nothing to promote; 1 means refused. One line per run is appended to
_logs/promotions.log in the live lake.

.PARAMETER ChecksFile
A text file with one PowerShell command per line, run in place of the built-in checks.
#>
[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$ReleaseRoot = "",
    [string]$LakeRoot = "",
    [string]$ScratchRoot = "",
    [string]$ChecksFile = "",
    [string]$AfterPromote = "uv sync",
    [string]$TaskNamePattern = "NFLData_*",
    [string[]]$PersistentTaskNames = @("NFLData_StreamCollector"),
    [int]$TaskWaitMinutes = 40,
    [switch]$IncludeBronzeMarkets
)

$ErrorActionPreference = "Continue"
$ProgressPreference = "SilentlyContinue"
. (Join-Path $PSScriptRoot "_job_common.ps1")

foreach ($name in @("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_PREFIX")) {
    Remove-Item -LiteralPath "Env:$name" -ErrorAction SilentlyContinue
}

$BuiltInChecks = @(
    'uv sync',
    'uv run ruff format --check',
    'uv run ruff check',
    'uv run pytest',
    'uv run python -m nfl_lake.platform.vocabulary --code',
    'uv run python -m nfl_lake silver build nfl; if ($LASTEXITCODE -eq 3) { uv run python -m nfl_lake silver build nfl --allow-recent-lag }; exit $LASTEXITCODE',
    'uv run python -m nfl_lake silver build dfs',
    'uv run python -m nfl_lake gold build features',
    'uv run python -m nfl_lake gold build projections',
    'uv run python -m nfl_lake bronze capture --job snapshot --sources bovada',
    'uv run python -m nfl_lake bronze compact --include-open-hour',
    'uv run python -m nfl_lake silver build markets',
    'uv run python -m nfl_lake gold build market-signals'
)
$LakeFoldersTheChecksRead = @("silver", "gold", "manifest", "bronze\nflverse", "bronze\stat_api", "bronze\intake", "bronze\weather")

function Invoke-Git {
    param([Parameter(Mandatory = $true)][string]$WorkingDir, [Parameter(Mandatory = $true)][string[]]$GitArgs)
    $lines = @(& git -c safe.directory=* -C $WorkingDir @GitArgs 2>$null)
    return [pscustomobject]@{ ExitCode = $LASTEXITCODE; Lines = $lines }
}

function Get-Worktrees {
    param([Parameter(Mandatory = $true)][string]$WorkingDir)
    $worktrees = @()
    $current = $null
    foreach ($line in (Invoke-Git -WorkingDir $WorkingDir -GitArgs @("worktree", "list", "--porcelain")).Lines) {
        if ($line -like "worktree *") {
            $current = [pscustomobject]@{ Path = $line.Substring(9); Branch = "" }
            $worktrees += $current
        } elseif ($line -like "branch *" -and $null -ne $current) {
            $current.Branch = $line.Substring(7)
        }
    }
    return $worktrees
}

function Invoke-InFolder {
    param([Parameter(Mandatory = $true)][string]$WorkingDir, [Parameter(Mandatory = $true)][string]$CommandText)
    Push-Location -LiteralPath $WorkingDir
    try {
        & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -Command "$CommandText; exit `$LASTEXITCODE" | Out-Host
        return $LASTEXITCODE
    } finally {
        Pop-Location
    }
}

function Write-PromotionLog {
    param([Parameter(Mandatory = $true)][string]$Text)
    $logDir = Join-Path $LakeRoot "_logs"
    New-Item -ItemType Directory -Force -Path $logDir | Out-Null
    $stamp = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    [System.IO.File]::AppendAllText((Join-Path $logDir "promotions.log"), "$stamp $Text`n")
    Write-Output $Text
}

$RepoRoot = Resolve-RepoRoot -RepoRoot $RepoRoot -ScriptRoot $PSScriptRoot
$worktrees = @(Get-Worktrees -WorkingDir $RepoRoot)
if ($worktrees.Count -eq 0) {
    Write-Output "promote: '$RepoRoot' is not a git checkout"
    exit 1
}
if ([string]::IsNullOrWhiteSpace($ReleaseRoot)) {
    $releaseWorktree = $worktrees | Where-Object { $_.Branch -eq "refs/heads/release" } | Select-Object -First 1
    if ($null -eq $releaseWorktree) {
        Write-Output "promote: no checkout is on the release branch; create one with 'git worktree add <folder> -b release master'"
        exit 1
    }
    $ReleaseRoot = $releaseWorktree.Path
}
$ReleaseRoot = Resolve-NormalizedPath -PathText $ReleaseRoot
if ([string]::IsNullOrWhiteSpace($LakeRoot)) {
    $LakeRoot = if (-not [string]::IsNullOrWhiteSpace($env:NFL_LAKE_ROOT)) { $env:NFL_LAKE_ROOT } else { Join-Path $worktrees[0].Path "data" }
}
$LakeRoot = Resolve-NormalizedPath -PathText $LakeRoot
if ([string]::IsNullOrWhiteSpace($ScratchRoot)) { $ScratchRoot = Join-Path $env:TEMP "nfl_data-promote" }

$candidate = [string](Invoke-Git -WorkingDir $RepoRoot -GitArgs @("rev-parse", "refs/heads/master")).Lines[0]
$releaseBefore = [string](Invoke-Git -WorkingDir $ReleaseRoot -GitArgs @("rev-parse", "HEAD")).Lines[0]
if ([string]::IsNullOrWhiteSpace($candidate) -or [string]::IsNullOrWhiteSpace($releaseBefore)) {
    Write-Output "promote: could not read master or the release checkout at '$ReleaseRoot'"
    exit 1
}
if ($candidate -eq $releaseBefore) {
    Write-Output "promote: release is already at master ($($candidate.Substring(0, 7))); nothing to promote"
    exit 0
}
if ((Invoke-Git -WorkingDir $RepoRoot -GitArgs @("merge-base", "--is-ancestor", $releaseBefore, $candidate)).ExitCode -ne 0) {
    Write-Output "promote: release ($($releaseBefore.Substring(0, 7))) is not behind master, so it cannot be fast-forwarded"
    exit 1
}
if ((Invoke-Git -WorkingDir $ReleaseRoot -GitArgs @("status", "--porcelain")).Lines.Count -gt 0) {
    Write-Output "promote: the release checkout at '$ReleaseRoot' holds uncommitted changes"
    exit 1
}

$diffPaths = @(Invoke-Git -WorkingDir $RepoRoot -GitArgs @("diff", "--name-only", $releaseBefore, $candidate)).Lines
$touchesMarketPaths = @($diffPaths | Where-Object { $_ -match '^(nfl_lake/(bronze/streams|silver/markets|gold/market_signals)/|catalog/(streams|watchlist)\.yml$)' }).Count -gt 0
if ($IncludeBronzeMarkets -or $touchesMarketPaths) {
    $LakeFoldersTheChecksRead += "bronze\markets"
}

$runDir = Join-Path $ScratchRoot ("{0}_{1}" -f (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ"), $candidate.Substring(0, 7))
$candidateDir = Join-Path $runDir "candidate"
$scratchLake = Join-Path $runDir "lake"
New-Item -ItemType Directory -Force -Path $scratchLake | Out-Null
if ((Invoke-Git -WorkingDir $RepoRoot -GitArgs @("worktree", "add", "--detach", $candidateDir, $candidate)).ExitCode -ne 0) {
    Write-Output "promote: could not check out $($candidate.Substring(0, 7)) into '$candidateDir'"
    exit 1
}

foreach ($folder in $LakeFoldersTheChecksRead) {
    $source = Join-Path $LakeRoot $folder
    if (Test-Path -LiteralPath $source) {
        & robocopy $source (Join-Path $scratchLake $folder) /E /NFL /NDL /NJH /NJS /NP /R:2 /W:2 | Out-Null
        if ($LASTEXITCODE -ge 8) {
            Write-PromotionLog -Text "refused $($candidate.Substring(0, 7)): could not copy '$folder' into the scratch lake"
            exit 1
        }
    }
}

$checks = if ([string]::IsNullOrWhiteSpace($ChecksFile)) {
    $BuiltInChecks
} else {
    @(Get-Content -LiteralPath $ChecksFile | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
}
$liveLakeBefore = $env:NFL_LAKE_ROOT
$env:NFL_LAKE_ROOT = $scratchLake
$failedCheck = ""
try {
    foreach ($check in $checks) {
        Write-Output "promote: checking: $check"
        $checkExit = Invoke-InFolder -WorkingDir $candidateDir -CommandText $check
        if ($checkExit -ne 0) {
            $failedCheck = "$check (exit $checkExit)"
            break
        }
    }
} finally {
    $env:NFL_LAKE_ROOT = $liveLakeBefore
}
if ($failedCheck -ne "") {
    Invoke-Git -WorkingDir $RepoRoot -GitArgs @("worktree", "remove", "--force", $candidateDir) | Out-Null
    Write-PromotionLog -Text "refused $($candidate.Substring(0, 7)): $failedCheck; scratch lake kept at $scratchLake"
    exit 1
}

function Test-IsAdministrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($identity)
    return $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

$isAdministrator = Test-IsAdministrator
$pausedTasks = @()
if (-not [string]::IsNullOrWhiteSpace($TaskNamePattern)) {
    if ($isAdministrator) {
        $pausedTasks = @(Get-ScheduledTask -TaskName $TaskNamePattern -ErrorAction SilentlyContinue | Where-Object { $_.State -ne "Disabled" })
    } else {
        $persistentText = if ($PersistentTaskNames.Count -gt 0) { $PersistentTaskNames -join ", " } else { "none" }
        Write-Warning "Not running as Administrator; skipped pausing/restarting scheduled tasks matching '$TaskNamePattern' (persistent tasks left running/enabled: $persistentText)."
    }
}
$promoted = $false
$afterExit = 0
$stoppedPersistentTasks = @()
try {
    foreach ($task in $pausedTasks) { Disable-ScheduledTask -TaskName $task.TaskName | Out-Null }
    foreach ($task in $pausedTasks) {
        if (($PersistentTaskNames -contains $task.TaskName) -and ($task.State -eq "Running")) {
            Stop-ScheduledTask -TaskName $task.TaskName -ErrorAction SilentlyContinue | Out-Null
            $stoppedPersistentTasks += $task
        }
    }
    $deadline = (Get-Date).AddMinutes($TaskWaitMinutes)
    while ($pausedTasks.Count -gt 0 -and @(Get-ScheduledTask -TaskName $TaskNamePattern | Where-Object { $_.State -eq "Running" }).Count -gt 0) {
        if ((Get-Date) -gt $deadline) { throw "a scheduled job was still running after $TaskWaitMinutes minutes" }
        Start-Sleep -Seconds 5
    }
    if ((Invoke-Git -WorkingDir $ReleaseRoot -GitArgs @("merge", "--ff-only", $candidate)).ExitCode -ne 0) {
        throw "git could not fast-forward the release checkout"
    }
    $afterExit = Invoke-InFolder -WorkingDir $ReleaseRoot -CommandText $AfterPromote
    if ($afterExit -ne 0) {
        Invoke-Git -WorkingDir $ReleaseRoot -GitArgs @("reset", "--hard", $releaseBefore) | Out-Null
        Invoke-InFolder -WorkingDir $ReleaseRoot -CommandText $AfterPromote | Out-Null
        throw "'$AfterPromote' failed in the release checkout (exit $afterExit); it was put back to $($releaseBefore.Substring(0, 7))"
    }
    $promoted = $true
} catch {
    Write-PromotionLog -Text "refused $($candidate.Substring(0, 7)): $($_.Exception.Message)"
} finally {
    foreach ($task in $pausedTasks) { Enable-ScheduledTask -TaskName $task.TaskName | Out-Null }
    foreach ($task in $stoppedPersistentTasks) {
        Start-ScheduledTask -TaskName $task.TaskName -ErrorAction SilentlyContinue | Out-Null
    }
}

Invoke-Git -WorkingDir $RepoRoot -GitArgs @("worktree", "remove", "--force", $candidateDir) | Out-Null
if (-not $promoted) { exit 1 }
Remove-Item -LiteralPath $runDir -Recurse -Force -ErrorAction SilentlyContinue
Write-PromotionLog -Text "promoted $($releaseBefore.Substring(0, 7)) -> $($candidate.Substring(0, 7))"
exit 0
