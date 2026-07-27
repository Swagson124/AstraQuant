from pathlib import Path


def test_launcher_delegates_to_python_cli_with_literal_arguments() -> None:
    launcher = Path("tools/run_claude_step.ps1").read_text(encoding="utf-8")

    assert "Resolve-Path -LiteralPath" in launcher
    assert ".venv\\Scripts\\python.exe" in launcher
    assert "-m tradebot.automation.cli run-claude" in launcher
    assert "@args" in launcher
    assert "Invoke-Expression" not in launcher
