<#
.SYNOPSIS
    PreToolUse guard for Edit/Write/Bash. Reads the hook's JSON payload from
    stdin and either allows (exit 0) or blocks (exit 2, reason on stderr).

.DESCRIPTION
    Blocks, independent of which named worktree is active:
      - any path or command touching .env / credentials / secrets / private keys
      - any Edit/Write path, or Bash command, referencing the conflicted
        primary C:\Projects\TradingBot worktree outside a \.worktrees\ path
      - Bash commands invoking network tools (curl, wget, Invoke-WebRequest,
        Invoke-RestMethod, iwr, irm)
      - Bash commands referencing broker/paper/live trading endpoints
      - destructive git (reset --hard, checkout -- / checkout ., clean -f,
        push --force/-f, branch -D)

    Uses the exit-code hook contract (exit 2 = block, stderr text is
    surfaced to Claude as the reason; exit 0 = allow) rather than the
    newer JSON-on-stdout permissionDecision schema. Confirmed present in
    the installed Claude Code build (2.1.220, native): its status===2
    branch builds blockingError from stderr ("No stderr output" if
    empty), matching this script's behavior exactly. If a future
    installed build drops exit-code support, this guard fails closed
    (no tool call is silently permitted by a mis-wired hook) rather than
    guessing at an unverified schema.
#>

$ErrorActionPreference = 'Stop'

function Block([string]$Reason) {
    [Console]::Error.WriteLine("guard-tool-use: BLOCKED - $Reason")
    exit 2
}

$raw = [Console]::In.ReadToEnd()
if ([string]::IsNullOrWhiteSpace($raw)) {
    # No payload at all is not a decision this guard can make safely.
    Block("empty PreToolUse payload")
}

try {
    $payload = $raw | ConvertFrom-Json
} catch {
    Block("PreToolUse payload was not valid JSON")
}

$toolName = [string]$payload.tool_name
$toolInput = $payload.tool_input

$primaryWorktreeRoot = 'C:\Projects\TradingBot'

$secretPattern = '(?i)(\.env(\.|$|[\\/])|credential|secret|\.pem$|id_rsa|\.key$)'
$destructiveGitPattern = '(?i)(git\s+reset\s+--hard|git\s+checkout\s+(--|\.)|git\s+clean\s+-f|git\s+push\s+(--force|-f)\b|git\s+branch\s+-D)'
$networkPattern = '(?i)(\bcurl\b|\bwget\b|Invoke-WebRequest|Invoke-RestMethod|\biwr\b|\birm\b)'
$brokerLivePattern = '(?i)(alpaca|paper[-_]api|paper_trading|run_paper_trading|tradebot\.live|--mode\s+live|--live\b)'

function Test-PrimaryWorktreeViolation([string]$Text) {
    if ([string]::IsNullOrEmpty($Text)) { return $false }
    $escapedRoot = [regex]::Escape($primaryWorktreeRoot)
    # Every occurrence of the primary root must individually be immediately
    # followed by a `.worktrees` segment (backslash or forward-slash variant)
    # to be safe. A root occurrence anywhere else in the text -- even when an
    # approved `.worktrees` path also appears elsewhere -- is a violation.
    $allowedSuffix = '[\\/]\.worktrees[\\/]'
    $violationPattern = "(?i)$escapedRoot(?!$allowedSuffix)"
    return [bool]($Text -match $violationPattern)
}

switch ($toolName) {
    { $_ -in @('Edit', 'Write') } {
        $filePath = [string]$toolInput.file_path

        if ($filePath -match $secretPattern) {
            Block("path '$filePath' looks like a secret/credential file")
        }
        if (Test-PrimaryWorktreeViolation $filePath) {
            Block("path '$filePath' targets the conflicted primary worktree outside .worktrees")
        }
    }
    'Bash' {
        $command = [string]$toolInput.command

        if ($command -match $secretPattern) {
            Block("command references a secret/credential file: $command")
        }
        if (Test-PrimaryWorktreeViolation $command) {
            Block("command targets the conflicted primary worktree outside .worktrees: $command")
        }
        if ($command -match $destructiveGitPattern) {
            Block("destructive git operation: $command")
        }
        if ($command -match $networkPattern) {
            Block("network tool invocation is not allowed: $command")
        }
        if ($command -match $brokerLivePattern) {
            Block("broker/paper/live trading command is not allowed: $command")
        }
    }
    default {
        # Not a guarded tool; allow.
    }
}

exit 0
