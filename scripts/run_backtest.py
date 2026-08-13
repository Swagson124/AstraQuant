"""Phase 8 Task 8 local backtest CLI: `python scripts/run_backtest.py --config
... --data ... [--data ...] --output ...`.

A thin argparse wrapper over `tradebot.backtest.runner.run_backtest` --
every input is an explicit local flag; there is no environment-variable
fallback and no implicit config/data discovery. Never imports Alpaca or any
broker module, and never reads `.env` (grep this file: neither `os.environ`
nor `os.getenv` appears). On success, prints the exact output artifact
directory path and exits 0. On an ordinary refusal (missing file, URL
input, malformed config/data, unsupported composition), prints a clean
one-line error to stderr and exits 1 -- never a raw traceback. Any other,
genuinely unexpected exception is allowed to propagate as a traceback and a
nonzero exit, since that is not an "ordinary refusal".
"""

from __future__ import annotations

import argparse
import sys

from tradebot.backtest.runner import RunBacktestError, run_backtest


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_backtest.py",
        description="Run one local, deterministic Phase 8 backtest and write its canonical "
        "artifact set.",
    )
    parser.add_argument(
        "--config", required=True, help="Path to a local backtest config YAML file."
    )
    parser.add_argument(
        "--data",
        required=True,
        nargs="+",
        help="One or more paths to local JSONL bar data files.",
    )
    parser.add_argument(
        "--output", required=True, help="Directory to write the run's artifact set into."
    )
    parser.add_argument(
        "--runtime-config-dir",
        required=False,
        default=None,
        help="Local directory holding settings.yaml/risk.yaml/strategies/ to compose this run "
        "from (Task 9). Defaults to the committed config/ directory if omitted.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    kwargs = {}
    if args.runtime_config_dir is not None:
        kwargs["runtime_config_dir"] = args.runtime_config_dir
    try:
        result_dir = run_backtest(args.config, args.data, args.output, **kwargs)
    except RunBacktestError as exc:
        print(f"run_backtest refused: {exc}", file=sys.stderr)
        return 1
    print(result_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
