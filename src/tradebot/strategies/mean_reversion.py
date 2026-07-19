"""Production mean-reversion strategy (PROJECT.md §13 Phase 6 Step 4).

One concrete class backs both spy_mean_reversion and qqq_mean_reversion —
they differ only in their typed MeanReversionParameters. Long-only:
enters when price closes at or below entry_threshold_sigma population
standard deviations under the rolling mean, exits when price closes back
at or above that same mean. _long_signal_episode_active records only
that an ENTER_LONG recommendation has been emitted for the current
qualifying episode — it is never a real position, order, or fill; this
strategy never reads or requires an execution outcome (D2/D3).
"""

from __future__ import annotations

from tradebot.core.config import MeanReversionParameters
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import Strategy, register_strategy
from tradebot.strategies.indicators import RollingMeanStd


@register_strategy("mean_reversion")
class MeanReversionStrategy(Strategy):
    """Long-only mean-reversion entry/exit signal generator."""

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        timeframe: Timeframe,
        parameters: MeanReversionParameters,
    ) -> None:
        super().__init__(strategy_id, symbol, timeframe, parameters)
        self._rolling_mean_std = RollingMeanStd(parameters.moving_average_period)
        self._long_signal_episode_active = False

    def on_bar(self, bar: Bar) -> list[Signal]:
        if not self._advance(bar):
            return []

        signals: list[Signal] = []
        current = self._rolling_mean_std.value()
        if current is not None:
            mean, population_std = current
            if not self._long_signal_episode_active:
                lower_threshold = mean - self.parameters.entry_threshold_sigma * population_std
                if bar.close <= lower_threshold:
                    signals.append(
                        Signal(
                            strategy_id=self.strategy_id,
                            symbol=self.symbol,
                            timeframe=self.timeframe,
                            action=SignalAction.ENTER_LONG,
                            decision_time=bar.end,
                            reason=(
                                f"close {bar.close} <= mean {mean} - "
                                f"{self.parameters.entry_threshold_sigma} * std {population_std}"
                            ),
                        )
                    )
                    self._long_signal_episode_active = True
            else:
                if bar.close >= mean:
                    signals.append(
                        Signal(
                            strategy_id=self.strategy_id,
                            symbol=self.symbol,
                            timeframe=self.timeframe,
                            action=SignalAction.EXIT_LONG,
                            decision_time=bar.end,
                            reason=f"close {bar.close} >= mean {mean}",
                        )
                    )
                    self._long_signal_episode_active = False

        self._rolling_mean_std.update(bar.close)
        return signals
