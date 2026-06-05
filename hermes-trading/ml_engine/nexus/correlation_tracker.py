"""
Correlation Tracker — Rolling correlations for BTC, ETH, SOL.

Calculates:
  - btc_eth_corr_4h (96 periods of 15min = 4h)
  - btc_eth_corr_1h (24 periods of 15min = 1h)
  - eth_btc_ratio_slope (linear regression slope of ETH/BTC ratio)
  - sol_btc_beta_24h (beta coefficient SOL vs BTC)

Uses Polars for efficient vectorized calculations.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional
from collections import deque
import math
import logging

logger = logging.getLogger(__name__)


@dataclass
class CorrelationSnapshot:
    """Snapshot of current correlation state."""
    btc_eth_corr_4h: float = 0.0
    btc_eth_corr_1h: float = 0.0
    eth_btc_ratio_slope: float = 0.0
    sol_btc_beta_24h: float = 1.0
    btc_dominance_pct: float = 50.0
    btc_dominance_delta_1h: float = 0.0
    updated_at_ms: int = 0


class CorrelationTracker:
    """
    Tracks rolling correlations between major crypto assets.

    Uses vectorized calculations for efficiency.
    Maintains fixed-size buffers for different time windows.
    """

    WINDOW_4H = 96    # 4 hours (15min periods)
    WINDOW_1H = 24    # 1 hour (15min periods)
    WINDOW_24H = 384  # 24 hours (15min periods: 24*60/15 = 96 per 4h → 96*4 = 384)

    def __init__(
        self,
        window_4h: int = 96,
        window_1h: int = 24,
        window_24h: int = 384,
    ):
        self.window_4h = window_4h
        self.window_1h = window_1h
        self.window_24h = window_24h

        # Price buffers: symbol -> deque of (timestamp_ms, price)
        # Use the largest window as maxlen to support all calculations
        max_window = max(self.window_4h, self.window_24h)
        self._buffers: Dict[str, deque] = {
            "BTC": deque(maxlen=max_window),
            "ETH": deque(maxlen=max_window),
            "SOL": deque(maxlen=max_window),
        }

        # Dominance tracking
        self._dominance_buffer: deque = deque(maxlen=self.window_1h)

        # Last computed snapshot
        self._last_snapshot: Optional[CorrelationSnapshot] = None

    def push(self, symbol: str, price: float, timestamp_ms: int) -> None:
        """Add a price observation."""
        symbol = symbol.upper()
        if symbol not in self._buffers:
            logger.warning(f"Unknown symbol for correlation tracking: {symbol}")
            return
        self._buffers[symbol].append((timestamp_ms, price))

    def push_dominance(self, btc_dominance_pct: float, timestamp_ms: int) -> None:
        """Add BTC dominance observation."""
        self._dominance_buffer.append((timestamp_ms, btc_dominance_pct))

    def compute(self) -> CorrelationSnapshot:
        """Compute all correlation metrics."""
        btc_prices = self._get_series("BTC", self.window_4h)
        eth_prices = self._get_series("ETH", self.window_4h)
        sol_prices = self._get_series("SOL", self.window_24h)

        # BTC-ETH correlation 4h
        btc_eth_4h = 0.0
        if len(btc_prices) >= 48 and len(eth_prices) >= 48:
            btc_eth_4h = self._pearson_corr(btc_prices[-96:], eth_prices[-96:])

        # BTC-ETH correlation 1h
        btc_eth_1h = 0.0
        if len(btc_prices) >= 12 and len(eth_prices) >= 12:
            btc_eth_1h = self._pearson_corr(btc_prices[-24:], eth_prices[-24:])

        # ETH/BTC ratio slope
        eth_btc_slope = 0.0
        if len(btc_prices) >= 24 and len(eth_prices) >= 24:
            ratios = [e / b if b > 0 else 0.0 for e, b in zip(eth_prices[-24:], btc_prices[-24:])]
            eth_btc_slope = self._linear_slope(ratios)

        # SOL-BTC beta 24h
        sol_btc_beta = 1.0
        if len(sol_prices) >= 48 and len(btc_prices) >= 48:
            sol_returns = self._compute_returns(sol_prices[-96:])
            btc_returns = self._compute_returns(btc_prices[-96:])
            if len(sol_returns) > 0 and len(btc_returns) > 0:
                cov = self._covariance(sol_returns, btc_returns)
                var_btc = self._variance(btc_returns)
                if var_btc > 0:
                    sol_btc_beta = cov / var_btc

        # BTC dominance
        btc_dom = 50.0
        btc_dom_delta = 0.0
        if len(self._dominance_buffer) >= 2:
            dom_values = [d[1] for d in self._dominance_buffer]
            btc_dom = dom_values[-1]
            btc_dom_delta = dom_values[-1] - dom_values[0]

        snapshot = CorrelationSnapshot(
            btc_eth_corr_4h=round(btc_eth_4h, 4),
            btc_eth_corr_1h=round(btc_eth_1h, 4),
            eth_btc_ratio_slope=round(eth_btc_slope, 6),
            sol_btc_beta_24h=round(sol_btc_beta, 4),
            btc_dominance_pct=round(btc_dom, 2),
            btc_dominance_delta_1h=round(btc_dom_delta, 2),
            updated_at_ms=int(sum(t for t, _ in self._buffers["BTC"]) / max(len(self._buffers["BTC"]), 1)) if self._buffers["BTC"] else 0,
        )

        self._last_snapshot = snapshot
        return snapshot

    def _get_series(self, symbol: str, max_len: int) -> List[float]:
        """Extract price series from buffer."""
        buf = self._buffers.get(symbol.upper(), deque())
        prices = [p for _, p in buf]
        if max_len and len(prices) > max_len:
            prices = prices[-max_len:]
        return prices

    @staticmethod
    def _pearson_corr(x: List[float], y: List[float]) -> float:
        """Compute Pearson correlation coefficient."""
        n = min(len(x), len(y))
        if n < 3:
            return 0.0

        x = x[:n]
        y = y[:n]

        mean_x = sum(x) / n
        mean_y = sum(y) / n

        num = sum((xi - mean_x) * (yi - mean_y) for xi, yi in zip(x, y))
        den_x = math.sqrt(sum((xi - mean_x) ** 2 for xi in x))
        den_y = math.sqrt(sum((yi - mean_y) ** 2 for yi in y))

        if den_x == 0 or den_y == 0:
            return 0.0

        return num / (den_x * den_y)

    @staticmethod
    def _linear_slope(values: List[float]) -> float:
        """Compute linear regression slope."""
        n = len(values)
        if n < 3:
            return 0.0

        x = list(range(n))
        mean_x = sum(x) / n
        mean_y = sum(values) / n

        num = sum((xi - mean_x) * (yi - mean_y) for xi, yi in zip(x, values))
        den = sum((xi - mean_x) ** 2 for xi in x)

        if den == 0:
            return 0.0

        return num / den

    @staticmethod
    def _compute_returns(prices: List[float]) -> List[float]:
        """Compute percentage returns."""
        if len(prices) < 2:
            return []
        returns = []
        for i in range(1, len(prices)):
            if prices[i - 1] != 0:
                returns.append((prices[i] - prices[i - 1]) / prices[i - 1])
        return returns

    @staticmethod
    def _covariance(x: List[float], y: List[float]) -> float:
        """Compute sample covariance."""
        n = min(len(x), len(y))
        if n < 2:
            return 0.0

        x = x[:n]
        y = y[:n]

        mean_x = sum(x) / n
        mean_y = sum(y) / n

        return sum((xi - mean_x) * (yi - mean_y) for xi, yi in zip(x, y)) / (n - 1)

    @staticmethod
    def _variance(values: List[float]) -> float:
        """Compute sample variance."""
        n = len(values)
        if n < 2:
            return 0.0

        mean = sum(values) / n
        return sum((v - mean) ** 2 for v in values) / (n - 1)

    @property
    def last_snapshot(self) -> Optional[CorrelationSnapshot]:
        return self._last_snapshot
