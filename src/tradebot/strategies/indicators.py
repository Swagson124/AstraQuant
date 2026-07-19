"""Pure, Bar-free stateful indicators for Phase 6 strategies
(PROJECT.md §13.3). Each indicator owns its own buffered state,
accepts only primitive numeric inputs, and depends on nothing outside
the Python standard library.
"""

from collections import deque


def _validate_period(period: int, name: str) -> None:
    if isinstance(period, bool) or not isinstance(period, int):
        raise ValueError(f"{name} must be a positive int, got {period!r}")
    if period <= 0:
        raise ValueError(f"{name} must be positive, got {period}")


class RollingMeanStd:
    """Rolling mean and population standard deviation over the most
    recent `window` closes."""

    def __init__(self, window: int) -> None:
        _validate_period(window, "window")
        self._window = window
        self._values: deque[float] = deque(maxlen=window)

    def update(self, close: float) -> None:
        self._values.append(close)

    def value(self) -> tuple[float, float] | None:
        if len(self._values) < self._window:
            return None
        mean = sum(self._values) / self._window
        variance = sum((x - mean) ** 2 for x in self._values) / self._window
        return mean, variance**0.5


class EMA:
    """Exponential moving average, SMA-seeded at `period`."""

    def __init__(self, period: int) -> None:
        _validate_period(period, "period")
        self._period = period
        self._alpha = 2 / (period + 1)
        self._seed_buffer: list[float] = []
        self._value: float | None = None

    def update(self, close: float) -> None:
        if self._value is None:
            self._seed_buffer.append(close)
            if len(self._seed_buffer) == self._period:
                self._value = sum(self._seed_buffer) / self._period
            return
        self._value = self._alpha * close + (1 - self._alpha) * self._value

    def value(self) -> float | None:
        return self._value


class ATR:
    """Wilder-smoothed average true range, SMA-seeded at `period`."""

    def __init__(self, period: int) -> None:
        _validate_period(period, "period")
        self._period = period
        self._previous_close: float | None = None
        self._seed_buffer: list[float] = []
        self._value: float | None = None

    def update(self, high: float, low: float, close: float) -> None:
        if self._previous_close is None:
            true_range = high - low
        else:
            true_range = max(
                high - low,
                abs(high - self._previous_close),
                abs(low - self._previous_close),
            )

        if self._value is None:
            self._seed_buffer.append(true_range)
            if len(self._seed_buffer) == self._period:
                self._value = sum(self._seed_buffer) / self._period
        else:
            self._value = (self._value * (self._period - 1) + true_range) / self._period

        self._previous_close = close

    def value(self) -> float | None:
        return self._value


class RollingHighLow:
    """Rolling highest high and lowest low over the most recent
    `window` (high, low) pairs."""

    def __init__(self, window: int) -> None:
        _validate_period(window, "window")
        self._window = window
        self._pairs: deque[tuple[float, float]] = deque(maxlen=window)

    def update(self, high: float, low: float) -> None:
        self._pairs.append((high, low))

    def high(self) -> float | None:
        if len(self._pairs) < self._window:
            return None
        return max(h for h, _ in self._pairs)

    def low(self) -> float | None:
        if len(self._pairs) < self._window:
            return None
        return min(low for _, low in self._pairs)


class RollingVolumeAverage:
    """Rolling arithmetic mean over the most recent `window` volumes."""

    def __init__(self, window: int) -> None:
        _validate_period(window, "window")
        self._window = window
        self._volumes: deque[float] = deque(maxlen=window)

    def update(self, volume: float) -> None:
        self._volumes.append(volume)

    def average(self) -> float | None:
        if len(self._volumes) < self._window:
            return None
        return sum(self._volumes) / self._window
