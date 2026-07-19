"""Durable admission layer: trigger state, compare-and-reserve
transactions, entry/close reservations, and contingent protective
authorizations (Phase 7 architecture review, v5 §7 / v5.1).

Nested inside execution/ (not a new top-level package) per the
architecture review's explicit "admission/ or execution/admission/"
allowance — this keeps PROJECT.md §5's approved top-level folder
structure intact while still achieving the required purity boundary:
risk/ never imports this package or anything else in execution/, and this
package never imports brokers/ (enforced by
tests/test_architecture_boundaries.py).
"""
