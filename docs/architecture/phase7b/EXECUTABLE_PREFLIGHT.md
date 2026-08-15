# Phase 7B v5.28 — Executable Preflight Reproducibility Evidence

> **Archived preflight snapshot.** Phase 7 is complete; statements below describe the preflight
> boundary when captured. Use current source and `PROJECT.md` Phase 7 closure records for current
> behavior. Hash-attested historical evidence remains unchanged.

This document records the exact, real execution evidence for the durable Phase 7B preflight suite at `tests/preflight/phase7b/`. It supersedes nothing in `PHASE_7B_ARCHITECTURE.md`; it exists so Cowork (or anyone else) can independently re-run and verify the same result without needing prior session context.

## Environment

- Python: `3.14.6 (tags/v3.14.6:c63aec6, Jun 10 2026, 10:26:10) [MSC v.1944 64 bit (AMD64)]`
- SQLite (via Python's `sqlite3` module): `3.50.4`
- Project virtual environment: `.venv\Scripts\python.exe` (Windows)

## Recovery, not reconstruction

The three files below were produced and fully verified (73/73 passing) in the immediately preceding Claude Code session, in that session's own scratchpad directory:

```text
C:\Users\hanna\AppData\Local\Temp\claude\C--Projects-TradingBot\1a0699a3-91de-4dcf-892b-ebe7b419dff8\scratchpad\
    phase7b_v528_manifest.py
    test_phase7b_v528_full_integration.py
    test_phase7b_v526_preflight.py
```

All three still existed at that exact path when this durability task began — this is **exact recovery**, not reconstruction from conversational memory. Each file was copied byte-for-byte into its durable location, and SHA-256 was computed both before and after the copy to confirm exact fidelity.

| File | SHA-256 |
|---|---|
| `phase7b_v528_manifest.py` | `b965152c02246b4741f7132bca96e71c6ec5963f6a83355371dcc5e8322f0a69` (canonical Git-blob hash; corrected — see below) |
| `test_phase7b_v528_full_integration.py` | `dd0bf69800554b0d48aee60ba5b465c6c2d900d5cc1a5d49dfad4c77427d78df` |
| `test_phase7b_v526_preflight.py` | `c1ee8623a0bea1c7041788ebd7a0ac38fe17f766f170bcdcf16e54c5aee64f11` |

Hashes were identical before copying (scratchpad) and after copying (durable `tests/preflight/phase7b/`) — confirmed via `sha256sum` on both paths. No reconstruction, regeneration, or simplification was performed. The durable copies ran and passed with **zero modification** on the first execution from their new location (see below) — the pre-existing `sys.path` adjustments in each file (absolute path to `src/`, and the test file's own directory for the manifest import) remained valid unchanged, since they are computed relative to `__file__`, not hardcoded to the old scratchpad location.

### Canonical hash correction (Phase 7B D1 remediation)

Attestation hashes identify **canonical repository bytes** — the committed Git blob — not whatever byte sequence a given platform happens to materialize on checkout. `phase7b_v528_manifest.py` is canonical **LF text**; its authoritative SHA-256 is the SHA-256 of the committed Git blob, `b965152c02246b4741f7132bca96e71c6ec5963f6a83355371dcc5e8322f0a69`. The table below has been corrected to this value.

The previously documented `c08d6e69cf10972cd8949512ef5cdf156b500d95aba8275ba937a03f3796742e` was **not** a distinct attested artifact — it was a Windows CRLF working-tree materialization of the same LF blob, produced when `core.autocrlf=true` re-expanded line endings on checkout before `.gitattributes` carried an explicit rule for this path. That value is retired and is non-authoritative.

`test_phase7b_v528_full_integration.py` and `test_phase7b_v526_preflight.py` are exact-byte files governed by an exact-path `-text` rule in `.gitattributes`: no text/EOL filter is ever applied to them on checkin or checkout, on any platform, so their working-tree bytes are always identical to their committed blob bytes. `phase7b_v528_manifest.py` is instead governed by an exact-path `text eol=lf` rule, guaranteeing LF checkout on every platform regardless of `core.autocrlf`. After Git applies the committed `.gitattributes`, working-tree hashes for all three files must equal the canonical values in the table below — this is verified automatically by `tests/test_phase7b_preflight_attestation.py`.

**Excluded from automatic Ruff/Black rewriting.** `tests/preflight/phase7b/` is carved out of both tools' formatting scope (`pyproject.toml`: `[tool.ruff] extend-exclude`, `[tool.black] extend-exclude`) so neither can silently rewrite these hash-attested bytes to satisfy style rules. This does not affect pytest: the directory is still collected and executed normally (see `tests/preflight/phase7b -q` below), and the exclusion is scoped to exactly this path — no other test directory is affected.

## Commands executed

```powershell
git status --short
git diff -- CLAUDE.md
git diff --ignore-space-at-eol -- CLAUDE.md
git rev-parse HEAD
git rev-parse origin/master

sha256sum phase7b_v528_manifest.py test_phase7b_v528_full_integration.py test_phase7b_v526_preflight.py   # scratchpad, before copy
# (copy files)
sha256sum phase7b_v528_manifest.py test_phase7b_v528_full_integration.py test_phase7b_v526_preflight.py   # durable, after copy

.venv\Scripts\python.exe -m pytest tests\preflight\phase7b -v
.venv\Scripts\python.exe -m pytest tests -q
```

## Step 1 finding: no dirty-tree condition existed

Contrary to the reported condition, `git status --short` returned empty and `git diff -- CLAUDE.md` (both with and without `--ignore-space-at-eol`) returned no output at the time this task began. `git rev-parse HEAD` and `git rev-parse origin/master` were both `5b7a2622be24791a5e3ade7c2397efa64d0c7e0b` — identical, branch already up to date. No `git restore` was necessary; nothing was discarded.

## Phase 7B preflight result (durable path)

```text
$ .venv\Scripts\python.exe -m pytest tests\preflight\phase7b -v
platform win32 -- Python 3.14.6, pytest-9.1.1, pluggy-1.6.0
rootdir: C:\Projects\TradingBot
configfile: pyproject.toml
collected 73 items

tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_safety_insert_link_identity_claim_succeeds PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_linking_does_not_require_identity_prematurely PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_identity_assignment_and_claim_in_one_statement_fail PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_archive_target_rejects_repaired_accepts_permanently_quarantined_and_hold_resolves PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_partial_fill_episode_creation_links_reciprocally PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_opening_evidence_exact_and_immutable PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_changing_reservation_kind_or_parent_during_identity_assignment_fails PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_no_synthetic_trading_trigger_created PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_unrelated_future_object_does_not_invalidate_fingerprint PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_mutating_owned_object_invalidates_fingerprint PASSED
tests/preflight/phase7b/test_phase7b_v526_preflight.py::test_no_undefined_helper_or_constant PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_complete_manifest_installed_and_structurally_verified PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_no_selectively_installed_objects_all_owned_tables_present PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_fresh_path_rerun_is_verified_noop PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_fresh_path_drift_detected_on_checksum_mismatch PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_upgrade_path_preserves_transforms_archives_holds_and_targets PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_new_tables] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_additive_columns] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_final_table_create] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_entry_migration] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_close_migration] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_data_migration] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_table_swap] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_triggers] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migration_failure_injection_rolls_back_completely[after_ledger_write] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_signal_envelope_and_policy_snapshot_persistence PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_first_evaluation_attempt_claim_succeeds PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_second_active_attempt_for_same_trigger_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_second_attempt_permitted_once_first_is_terminal PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_lease_expires_at_recorded_and_in_valid_range PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_evidence_insertion_and_transition_to_external_evidence_complete PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_successful_committed_completion PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_retryable_failure_recorded PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_abandoned_attempt_recorded PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_illegal_committed_shape_without_finalized_at_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_illegal_failed_without_acquisition_result_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_illegal_claimed_with_outcome_set_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_terminal_committed_to_claimed_mutation_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_evidence_complete_transition_without_matching_evidence_rejected PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_normal_evidence_backed_committed_flow_succeeds PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_ordinary_entry_identity_assignment_and_claim PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_ordinary_strategy_exit_identity_assignment_and_claim PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_pending_entry_partial_close_identity_bound_to_exact_parent_and_envelope PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_ordinary_insertion_of_unsupported_close_kind_rejected[protective_stop] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_ordinary_insertion_of_unsupported_close_kind_rejected[daily_loss_liquidation] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_ordinary_insertion_of_unsupported_close_kind_rejected[drawdown_liquidation] PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_each_valid_safety_authorized_mapped_kind_follows_its_insertion_contract PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_active_hold_blocks_entry_insertion_and_dispatch PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_safety_authorization_full_lifecycle_creation_linking_identity_claim_consumption PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_authorization_expiration_releases_linked_reservation_exactly_once PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_hold_resolution_expires_remaining_authorizations PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_repaired_reservation_target_resolution PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_permanently_quarantined_entry_target_resolution PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_permanently_quarantined_close_target_resolution PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_permanently_quarantined_archive_target_resolution PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_parent_hold_cannot_resolve_with_active_targets PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_parent_hold_resolves_after_every_target_resolves PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_reservation_insertion_starts_at_revision_zero PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_every_ordinary_update_bumps_revision_exactly_once PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_revision_cannot_decrease_or_jump PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_direct_revision_manipulation_fails PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_repair_verification_requires_current_revision PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_stale_verification_cannot_resolve_a_target PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_verification_rows_cannot_update_or_delete PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_one_verification_cannot_resolve_multiple_targets PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_permanent_quarantine_cannot_carry_a_repair_verification PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_v526_safety_insert_link_identity_claim_succeeds PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_v526_no_synthetic_trading_trigger_created PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_v526_unrelated_future_object_does_not_invalidate_fingerprint PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_v526_mutating_owned_object_invalidates_fingerprint PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_new_reservation_cannot_insert_legacy_migration_v1 PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_new_reservation_cannot_assign_legacy_migration_v1_at_runtime PASSED
tests/preflight/phase7b/test_phase7b_v528_full_integration.py::test_migrated_legacy_identity_cannot_be_modified_afterward PASSED

============================= 73 passed in 25.65s =============================
```

73 tests collected: 11 from `test_phase7b_v526_preflight.py` + 62 from `test_phase7b_v528_full_integration.py` (the latter supersedes and extends all 55 tests from the prior v5.27 round — 3 of those were intentionally-failing "gap" tests in v5.27, now closed by v5.28's seven attempt triggers and rewritten as passing regressions under new names: `test_terminal_committed_to_claimed_mutation_rejected`, `test_evidence_complete_transition_without_matching_evidence_rejected`, `test_ordinary_insertion_of_unsupported_close_kind_rejected`).

**Zero failures. Zero `xfail` used to hide an invariant failure** — every test either exercises a real passing contract directly (`pytest.raises` around the operation that must fail, or a direct assertion the operation that must succeed produced the right row shape) or has been rewritten so its assertion is the real, current behavior, not a marked-expected failure.

The active-trigger set and superseded-trigger blacklist are asserted exactly by `test_complete_manifest_installed_and_structurally_verified`, which calls `phase7b_v528_manifest.verify_complete_manifest()`: it asserts the installed trigger set equals `EXPECTED_ACTIVE_TRIGGERS` exactly (no missing, no unexpected), and that none of `SUPERSEDED_TRIGGER_NAMES` is present.

## Full committed project-suite result

```text
$ .venv\Scripts\python.exe -m pytest tests -q
779 passed, 1 warning in 44.81s
```

779 = 706 (pre-existing Phase 7A baseline) + 73 (new Phase 7B preflight, now discovered automatically under `testpaths = ["tests"]`). The one warning is a pre-existing, unrelated `websockets.legacy` deprecation warning from a third-party dependency, not from any file touched in this task.

## Failures encountered while reproducing, and corrections made

**None.** The durable copies, run unmodified from `tests/preflight/phase7b/`, reproduced the exact 73-pass result from the prior session's scratchpad run on the first attempt. No diagnosis or correction was required — this document reports that fact rather than a fabricated failure/fix narrative.

## Confirmations

- No broker order (paper or live) was submitted at any point in this task.
- No Phase 7B production implementation code was added to `src/`. `tests/preflight/phase7b/phase7b_v528_manifest.py` is a test-only companion module (schema/migration/trigger DDL and a Python migration-engine harness for exercising it), not production code, and is not imported by anything under `src/`.
- No Phase 7B completion tag was created. Phase 7B implementation has not started.
