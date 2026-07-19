"""Production momentum-breakout strategy (PROJECT.md §13 Phase 6 Step 5).

Backs btc_momentum_breakout. Long-only: enters when price closes above
the prior rolling high with volume confirmation, exits on an ATR-based
trailing stop measured off the highest bar high observed since entry.
_long_signal_episode_active records only that an ENTER_LONG recommendation
has been emitted for the current qualifying episode — it is never a real
position, order, or fill; the trailing stop is derived purely from
observed bar highs, never an assumed entry or fill price (D2/D3).
"""

from __future__ import annotations

from tradebot.core.config import MomentumBreakoutParameters
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import Strategy, register_strategy
from tradebot.strategies.indicators import ATR, RollingHighLow, RollingVolumeAverage


@register_strategy("momentum_breakout")
class MomentumBreakoutStrategy(Strategy):
    """Long-only breakout entry / ATR-trailing-stop exit signal generator."""

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        timeframe: Timeframe,
        parameters: MomentumBreakoutParameters,
    ) -> None:
        super().__init__(strategy_id, symbol, timeframe, parameters)
        self._rolling_high_low = RollingHighLow(parameters.breakout_period)
        self._rolling_volume = RollingVolumeAverage(parameters.volume_period)
        self._atr = ATR(parameters.atr_period)
        self._long_signal_episode_active = False
        self._highest_high_since_signal_episode: float | None = None

    def on_bar(self, bar: Bar) -> list[Signal]:
        if not self._advance(bar):
            return []

        signals: list[Signal] = []
        self._atr.update(bar.high, bar.low, bar.close)

        if self._long_signal_episode_active:
            self._highest_high_since_signal_episode = max(
                self._highest_high_since_signal_episode,
                bar.high,
            )
            current_atr = self._atr.value()
            if current_atr is not None:
                peak = self._highest_high_since_signal_episode
                trailing_stop = peak - self.parameters.atr_trail_multiple * current_atr
                if bar.close <= trailing_stop:
                    signals.append(
                        Signal(
                            strategy_id=self.strategy_id,
                            symbol=self.symbol,
                            timeframe=self.timeframe,
                            action=SignalAction.EXIT_LONG,
                            decision_time=bar.end,
                            reason=(
                                f"close {bar.close} <= trailing stop {trailing_stop} "
                                f"(peak {peak} - {self.parameters.atr_trail_multiple} "
                                f"* atr {current_atr})"
                            ),
                        )
                    )
                    self._long_signal_episode_active = False
                    self._highest_high_since_signal_episode = None
        else:
            prior_high = self._rolling_high_low.high()
            prior_average_volume = self._rolling_volume.average()
            current_atr = self._atr.value()
            if (
                prior_high is not None
                and prior_average_volume is not None
                and current_atr is not None
                and bar.close > prior_high
                and bar.volume >= self.parameters.volume_multiple * prior_average_volume
            ):
                signals.append(
                    Signal(
                        strategy_id=self.strategy_id,
                        symbol=self.symbol,
                        timeframe=self.timeframe,
                        action=SignalAction.ENTER_LONG,
                        decision_time=bar.end,
                        reason=(
                            f"close {bar.close} > prior high {prior_high}, "
                            f"volume {bar.volume} >= {self.parameters.volume_multiple} * "
                            f"avg volume {prior_average_volume}"
                        ),
                    )
                )
                self._long_signal_episode_active = True
                self._highest_high_since_signal_episode = bar.high

        self._rolling_high_low.update(bar.high, bar.low)
        self._rolling_volume.update(bar.volume)
        return signals
