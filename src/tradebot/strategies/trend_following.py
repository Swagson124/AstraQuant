"""Production trend-following strategy (PROJECT.md §13 Phase 6 Step 6).

One concrete class backs both gld_trend_following and uso_trend_following —
they differ only in their typed TrendFollowingParameters. Long-only: enters
when the fast EMA is above the slow EMA and close is above both, exits on an
ATR-based trailing stop measured off the highest bar high observed since
entry. _long_signal_episode_active records only that an ENTER_LONG
recommendation has been emitted for the current qualifying episode — it is
never a real position, order, or fill; the trailing stop is derived purely
from observed bar highs, never an assumed entry or fill price (D2/D3).
"""

from __future__ import annotations

from tradebot.core.config import TrendFollowingParameters
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import Strategy, register_strategy
from tradebot.strategies.indicators import ATR, EMA


@register_strategy("trend_following")
class TrendFollowingStrategy(Strategy):
    """Long-only trend-following entry / ATR-trailing-stop exit signal generator."""

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        timeframe: Timeframe,
        parameters: TrendFollowingParameters,
    ) -> None:
        super().__init__(strategy_id, symbol, timeframe, parameters)
        self._fast_ema = EMA(parameters.fast_ema_period)
        self._slow_ema = EMA(parameters.slow_ema_period)
        self._atr = ATR(parameters.atr_period)
        self._long_signal_episode_active = False
        self._highest_high_since_signal_episode: float | None = None

    def on_bar(self, bar: Bar) -> list[Signal]:
        if not self._advance(bar):
            return []

        signals: list[Signal] = []

        self._fast_ema.update(bar.close)
        self._slow_ema.update(bar.close)
        self._atr.update(bar.high, bar.low, bar.close)

        fast_ema = self._fast_ema.value()
        slow_ema = self._slow_ema.value()
        current_atr = self._atr.value()

        if self._long_signal_episode_active:
            self._highest_high_since_signal_episode = max(
                self._highest_high_since_signal_episode,
                bar.high,
            )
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
            if (
                fast_ema is not None
                and slow_ema is not None
                and current_atr is not None
                and fast_ema > slow_ema
                and bar.close > fast_ema
                and bar.close > slow_ema
            ):
                signals.append(
                    Signal(
                        strategy_id=self.strategy_id,
                        symbol=self.symbol,
                        timeframe=self.timeframe,
                        action=SignalAction.ENTER_LONG,
                        decision_time=bar.end,
                        reason=(
                            f"fast ema {fast_ema} > slow ema {slow_ema}, "
                            f"close {bar.close} > fast ema and slow ema"
                        ),
                    )
                )
                self._long_signal_episode_active = True
                self._highest_high_since_signal_episode = bar.high

        return signals
