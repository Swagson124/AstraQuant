"""Production strategy-registration bootstrap (PROJECT.md §13.7).

The only place in the codebase that imports all three concrete strategy
modules together — solely for their `@register_strategy(...)` decorator
side effects. No dynamic package scanning and no strategy-type if/elif:
adding a fourth built-in strategy type means adding one import line here,
nothing else.
"""

from __future__ import annotations


def bootstrap_strategy_registry() -> None:
    """Import every built-in concrete strategy module so its
    `@register_strategy(...)` decorator runs.

    Idempotent via Python's module cache: a second call in the same
    process is a no-op import lookup, not a re-registration. Does not
    catch or suppress `ValueError` from a genuine conflicting
    registration (e.g. a test or a future module registering a
    different class under an already-taken strategy_type) — that error
    must still surface.
    """
    import tradebot.strategies.mean_reversion  # noqa: F401
    import tradebot.strategies.momentum_breakout  # noqa: F401
    import tradebot.strategies.trend_following  # noqa: F401
