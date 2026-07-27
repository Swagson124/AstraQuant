$ErrorActionPreference = "Stop"

$repo = Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")
$python = Resolve-Path -LiteralPath (Join-Path $repo ".venv\Scripts\python.exe")

& $python -m tradebot.automation.cli run-claude @args
exit $LASTEXITCODE

