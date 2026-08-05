# Task 3 — OTO protection lifecycle identity and models

## RED

Command:

```powershell
$env:PYTHONPATH = 'C:\Projects\TradingBot\.worktrees\phase-7b-slice-10\src'
& 'C:\Projects\TradingBot\.venv\Scripts\python.exe' -m pytest tests\test_identity.py tests\test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -vv
```

Observed exit code: `1`. Collection produced the intended missing-feature failures: `build_oto_close_reservation_id` could not be imported from `tradebot.core.identity`, and module `tradebot.execution.admission.oto_protection_models` did not exist.

## GREEN

Commands:

```powershell
$env:PYTHONPATH = 'C:\Projects\TradingBot\.worktrees\phase-7b-slice-10\src'
& 'C:\Projects\TradingBot\.venv\Scripts\python.exe' -m pytest tests\test_identity.py tests\test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -q
& 'C:\Projects\TradingBot\.venv\Scripts\python.exe' -O -m pytest tests\test_identity.py tests\test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -q
```

Observed: normal `5 passed, 70 deselected`; optimized `5 passed, 70 deselected, 1 warning` (pytest's expected optimization warning). The task implemented only identities, frozen DTO/error types, and their tests; no store or durable lifecycle writer was created.
