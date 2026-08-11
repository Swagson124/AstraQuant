# Test-only stand-in for the real `claude` executable.
# Controlled entirely by environment variables so pytest can script exact
# per-call behavior without ever invoking the real Claude Code binary.
#
# FAKE_CLAUDE_ARGV_LOG   - path to append this call's argv (one line)
# FAKE_CLAUDE_PLAN       - path to a JSON array of {stdout, stderr, exitCode}
# FAKE_CLAUDE_CALL_INDEX - path to a counter file (created/incremented here)

if ($env:FAKE_CLAUDE_ARGV_LOG) {
    ($args -join ' ') | Add-Content -Path $env:FAKE_CLAUDE_ARGV_LOG
}

$callIndex = 0
if ($env:FAKE_CLAUDE_CALL_INDEX) {
    if (Test-Path $env:FAKE_CLAUDE_CALL_INDEX) {
        $callIndex = [int](Get-Content -Path $env:FAKE_CLAUDE_CALL_INDEX -Raw)
    }
    Set-Content -Path $env:FAKE_CLAUDE_CALL_INDEX -Value ($callIndex + 1) -NoNewline
}

if (-not $env:FAKE_CLAUDE_PLAN -or -not (Test-Path $env:FAKE_CLAUDE_PLAN)) {
    Write-Error "fake_claude: no FAKE_CLAUDE_PLAN configured"
    exit 90
}

$plan = Get-Content -Path $env:FAKE_CLAUDE_PLAN -Raw | ConvertFrom-Json
if ($callIndex -ge $plan.Count) {
    $step = $plan[$plan.Count - 1]
} else {
    $step = $plan[$callIndex]
}

if ($step.stdout) { Write-Output $step.stdout }
if ($step.stderr) { [Console]::Error.WriteLine($step.stderr) }
exit [int]$step.exitCode
