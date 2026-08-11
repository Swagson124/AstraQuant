<#
.SYNOPSIS
    Persistent local retry loop around a single, resumed Claude Code print
    session for Phase 8 continuity work.

.DESCRIPTION
    First call:      <ClaudeExecutable> [ClaudeExecutableArgsPrefix] --print --session-id <uuid> --model sonnet --effort high ...
    Every call after: <ClaudeExecutable> [ClaudeExecutableArgsPrefix] --print --resume <uuid> --model sonnet --effort high ...

    The session UUID is generated once and persisted to -SessionIdFile (an
    ignored local runtime file), so re-running this script later resumes the
    same session rather than starting a new one.

    On each call, stdout+stderr is classified:
      - exit 0                                  -> re-read -StateFile; stop if
                                                     its .status is a terminal
                                                     value (audit_ready,
                                                     human_required, complete),
                                                     otherwise loop and resume.
      - exit nonzero + recognized usage/session/
        rate-limit text                          -> record a retry, sleep
                                                     -RetryDelaySeconds, loop
                                                     and resume.
      - exit nonzero, unrelated                  -> exit nonzero immediately,
                                                     no retry.

    -MaxCycles bounds the loop (default unbounded) so this script is usable
    both as a long-running supervisor and as a finite, testable process.
    -DryRun prints the command that would run and exits 0 without invoking
    -ClaudeExecutable at all -- no child process, real or fake, is started.

.PARAMETER ClaudeExecutableArgsPrefix
    Extra leading arguments inserted before the real Claude CLI arguments.
    Tests use this to route through PowerShell running the fake_claude.ps1
    fixture (-ClaudeExecutable powershell -ClaudeExecutableArgsPrefix
    <path-to-fake_claude.ps1>) instead of a real `claude` binary.
#>

param(
    [string]$ClaudeExecutable = 'claude',
    [string]$ClaudeExecutableArgsPrefix = '',
    [string]$SessionIdFile = (Join-Path $PSScriptRoot 'runtime\session-id.txt'),
    [string]$StateFile = (Join-Path $PSScriptRoot 'phase8-state.json'),
    [string]$RetryLogFile = (Join-Path $PSScriptRoot 'runtime\retry.log'),
    [int]$RetryDelaySeconds = 1200,
    [string]$NoProgressLogFile = (Join-Path $PSScriptRoot 'runtime\no-progress.log'),
    [int]$NoProgressDelaySeconds = 1200,
    [int]$MaxCycles = -1,
    [string]$LogDir = (Join-Path $PSScriptRoot 'logs'),
    [string]$Model = 'sonnet',
    [string]$Effort = 'high',
    [string]$PermissionMode = 'auto',
    [string]$Prompt = '',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'

$TerminalStatuses = @('audit_ready', 'human_required', 'complete')
$LimitPattern = '(?i)(usage limit|rate limit|quota exceeded|resets? at|try again (later|in))'

function Ensure-ParentDir([string]$Path) {
    $dir = Split-Path -Parent $Path
    if ($dir -and -not (Test-Path $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
}

function Get-SessionId {
    Ensure-ParentDir $SessionIdFile
    if (Test-Path $SessionIdFile) {
        $existing = (Get-Content -Path $SessionIdFile -Raw).Trim()
        if ($existing) { return $existing, $false }
    }
    $newId = [guid]::NewGuid().ToString()
    Set-Content -Path $SessionIdFile -Value $newId -NoNewline
    return $newId, $true
}

function Get-CurrentStatus {
    if (-not (Test-Path $StateFile)) { return $null }
    try {
        $state = Get-Content -Path $StateFile -Raw | ConvertFrom-Json
        return [string]$state.status
    } catch {
        return $null
    }
}

function Get-ProgressFingerprint {
    $head = (& git rev-parse HEAD 2>$null | Out-String).Trim()
    $status = (& git status --porcelain=v1 --untracked-files=all 2>$null | Out-String).Trim()
    $state = if (Test-Path $StateFile) { Get-Content -Path $StateFile -Raw } else { '' }
    return "$head`n$status`n$state"
}

function Invoke-ClaudeCall([string]$SessionId, [bool]$IsFirstCall) {
    $baseArgs = @()
    if ($ClaudeExecutableArgsPrefix) {
        # Test seam: route through `powershell -File <fixture>` instead of a
        # bare executable, so fake_claude.ps1 receives the remaining args
        # (--print, --session-id/--resume, ...) via its own $args.
        $baseArgs += @('-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', $ClaudeExecutableArgsPrefix)
    }

    $baseArgs += '--print'
    if ($IsFirstCall) {
        $baseArgs += @('--session-id', $SessionId)
    } else {
        $baseArgs += @('--resume', $SessionId)
    }
    $baseArgs += @(
        '--model', $Model,
        '--effort', $Effort,
        '--permission-mode', $PermissionMode
    )
    if ($Prompt) { $baseArgs += $Prompt }

    if ($DryRun) {
        Write-Output "DRY RUN: would run: $ClaudeExecutable $($baseArgs -join ' ')"
        return $null
    }

    Ensure-ParentDir (Join-Path $LogDir 'placeholder.log')
    # Native stderr merged via 2>&1 becomes a terminating ErrorRecord under
    # $ErrorActionPreference = 'Stop', even when the process exits 0/1
    # normally -- relax it only around this one external call.
    $previousErrorActionPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $stdout = & $ClaudeExecutable @baseArgs 2>&1
    $exitCode = $LASTEXITCODE
    $ErrorActionPreference = $previousErrorActionPreference

    $logLine = [ordered]@{
        timestamp = (Get-Date).ToUniversalTime().ToString('o')
        mode      = if ($IsFirstCall) { 'session-id' } else { 'resume' }
        exit_code = $exitCode
    } | ConvertTo-Json -Compress
    Add-Content -Path (Join-Path $LogDir 'supervisor.jsonl') -Value $logLine

    return [pscustomobject]@{
        Output   = ($stdout | Out-String)
        ExitCode = $exitCode
    }
}

function Record-Retry {
    Ensure-ParentDir $RetryLogFile
    $line = "$((Get-Date).ToUniversalTime().ToString('o')) WAITING_FOR_QUOTA retry"
    Add-Content -Path $RetryLogFile -Value $line
}

function Record-NoProgress {
    Ensure-ParentDir $NoProgressLogFile
    $line = "$((Get-Date).ToUniversalTime().ToString('o')) NO_PROGRESS backoff"
    Add-Content -Path $NoProgressLogFile -Value $line
}

if ($DryRun) {
    $sessionId, $isFirst = Get-SessionId
    Invoke-ClaudeCall -SessionId $sessionId -IsFirstCall $isFirst
    exit 0
}

$cycle = 0
$isFirstCall = $true
$sessionId, $sessionIsNew = Get-SessionId
$isFirstCall = $sessionIsNew

while ($true) {
    $cycle++
    if ($MaxCycles -ge 0 -and $cycle -gt $MaxCycles) {
        exit 0
    }

    $beforeProgress = Get-ProgressFingerprint
    $result = Invoke-ClaudeCall -SessionId $sessionId -IsFirstCall $isFirstCall
    $isFirstCall = $false

    if ($result.ExitCode -eq 0) {
        $status = Get-CurrentStatus
        if ($status -and $TerminalStatuses -contains $status) {
            exit 0
        }
        $afterProgress = Get-ProgressFingerprint
        if ($afterProgress -eq $beforeProgress) {
            Record-NoProgress
            if ($NoProgressDelaySeconds -gt 0) {
                Start-Sleep -Seconds $NoProgressDelaySeconds
            }
        }
        continue
    }

    if ($result.Output -match $LimitPattern) {
        Record-Retry
        if ($RetryDelaySeconds -gt 0) {
            Start-Sleep -Seconds $RetryDelaySeconds
        }
        continue
    }

    [Console]::Error.WriteLine("run-phase8-supervisor: unrelated Claude failure (exit $($result.ExitCode)): $($result.Output)")
    exit 1
}
