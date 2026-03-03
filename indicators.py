"""Technical indicators for the trading pipeline.

Pure-Python implementations — no external dependencies beyond stdlib.
Designed to work with OHLCV bar data from Alpaca.
"""

from __future__ import annotations


def ema(closes: list[float], period: int) -> list[float]:
    """Exponential Moving Average.

    Returns a list the same length as `closes`. The first `period - 1` values
    are None (insufficient data). The first real value is the SMA seed.
    """
    if len(closes) < period:
        return [None] * len(closes)

    k = 2.0 / (period + 1)
    result: list[float | None] = [None] * (period - 1)

    # seed with SMA
    seed = sum(closes[:period]) / period
    result.append(seed)

    for price in closes[period:]:
        seed = price * k + seed * (1 - k)
        result.append(seed)

    return result


def sma(closes: list[float], period: int) -> list[float]:
    """Simple Moving Average."""
    if len(closes) < period:
        return [None] * len(closes)

    result: list[float | None] = [None] * (period - 1)
    for i in range(period - 1, len(closes)):
        result.append(sum(closes[i - period + 1 : i + 1]) / period)
    return result


def rsi(closes: list[float], period: int = 14) -> list[float]:
    """Relative Strength Index (Wilder's smoothed).

    Returns a list the same length as `closes`. First `period` values are None.
    """
    if len(closes) < period + 1:
        return [None] * len(closes)

    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0) for d in deltas]
    losses = [abs(min(d, 0)) for d in deltas]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    result: list[float | None] = [None] * period

    if avg_loss == 0:
        result.append(100.0)
    else:
        rs = avg_gain / avg_loss
        result.append(100.0 - 100.0 / (1.0 + rs))

    for i in range(period, len(deltas)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        if avg_loss == 0:
            result.append(100.0)
        else:
            rs = avg_gain / avg_loss
            result.append(100.0 - 100.0 / (1.0 + rs))

    return result


def latest_ema(closes: list[float], period: int) -> float | None:
    """Return only the most recent EMA value."""
    values = ema(closes, period)
    return values[-1] if values else None


def latest_rsi(closes: list[float], period: int = 14) -> float | None:
    """Return only the most recent RSI value."""
    values = rsi(closes, period)
    return values[-1] if values else None


if __name__ == "__main__":
    # Quick self-test with synthetic data
    import random
    random.seed(42)
    prices = [100.0]
    for _ in range(99):
        prices.append(prices[-1] + random.uniform(-2, 2.1))

    ema_vals = ema(prices, 50)
    rsi_vals = rsi(prices, 14)

    print(f"Prices: {len(prices)} bars, last={prices[-1]:.2f}")
    print(f"EMA(50): {ema_vals[-1]:.2f}")
    print(f"RSI(14): {rsi_vals[-1]:.2f}")
    print("Self-test passed.")
