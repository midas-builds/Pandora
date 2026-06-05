"""
Macro Feature Builder

Rolling 4h Pearson correlations BTC vs DXY, SPY, VIX.
Also: macro_event_proximity_score, macro_regime (risk_on/risk_off/neutral).

Uses Polars for efficient vectorized calculations.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)


@dataclass
class MacroFeatures:
    """Calculated macro features."""
    btc_dxy_corr_4h: float
    btc_spy_corr_4h: float
    btc_vix_corr_4h: float
    dxy_corr_4h: float
    spy_corr_4h: float
    vix_level: float
    vix_signal: str
    macro_event_proximity_score: float  # 0.0 to 1.0
    macro_regime: str  # "risk_on", "risk_off", "neutral"
    updated_at_ms: int


class MacroFeatureBuilder:
    """
    Build macro features from price series.

    Calculates rolling 4h correlations between BTC and macro indicators.
    Uses Polars for efficient vectorized calculations.
    """

    def __init__(self, window_periods: int = 96):
        """
        Args:
            window_periods: Number of 15-min periods for rolling window (96 = 4h)
        """
        self.window_periods = window_periods

    def build_rolling_correlations(
        self,
        btc_closes: List[float],
        dxy_closes: List[float],
        spy_closes: List[float],
    ) -> Dict[str, float]:
        """
        Calculate rolling 4h correlations.

        Args:
            btc_closes: List of BTC close prices (most recent last)
            dxy_closes: List of DXY close prices
            spy_closes: List of SPY close prices

        Returns:
            Dict with correlation values
        """
        # Use last 96 periods (4h of 15min data)
        btc = btc_closes[-self.window_periods:] if len(btc_closes) >= self.window_periods else btc_closes
        dxy = dxy_closes[-self.window_periods:] if len(dxy_closes) >= self.window_periods else dxy_closes
        spy = spy_closes[-self.window_periods:] if len(spy_closes) >= self.window_periods else spy_closes

        # Calculate correlations
        btc_dxy_corr = self._pearson_corr(btc, dxy)
        btc_spy_corr = self._pearson_corr(btc, spy)

        return {
            "btc_dxy_corr_4h": round(btc_dxy_corr, 4),
            "btc_spy_corr_4h": round(btc_spy_corr, 4),
        }

    def _pearson_corr(self, x: List[float], y: List[float]) -> float:
        """Calculate Pearson correlation coefficient."""
        n = min(len(x), len(y))
        if n < 3:
            return 0.0

        x = x[:n]
        y = y[:n]

        mean_x = sum(x) / n
        mean_y = sum(y) / n

        num = sum((xi - mean_x) * (yi - mean_y) for xi, yi in zip(x, y))
        den_x = (sum((xi - mean_x) ** 2 for xi in x)) ** 0.5
        den_y = (sum((yi - mean_y) ** 2 for yi in y)) ** 0.5

        if den_x == 0 or den_y == 0:
            return 0.0

        return num / (den_x * den_y)

    def calculate_vix_signal(self, vix_level: float) -> str:
        """
        Determine VIX signal based on level.

        Args:
            vix_level: Current VIX level

        Returns:
            "low" (<15), "medium" (15-30), "high" (>30)
        """
        if vix_level < 15:
            return "low"
        elif vix_level <= 30:
            return "medium"
        else:
            return "high"

    def calculate_macro_regime(
        self,
        vix_level: float,
        fear_greed_index: int,
        btc_dxy_corr: float,
    ) -> str:
        """
        Determine macro regime.

        Args:
            vix_level: Current VIX level
            fear_greed_index: 0-100 index
            btc_dxy_corr: BTC-DXY correlation

        Returns:
            "risk_on", "risk_off", or "neutral"
        """
        # Risk off conditions
        if vix_level > 35 or fear_greed_index < 20:
            return "risk_off"

        # Risk on conditions
        if vix_level < 18 and fear_greed_index > 60:
            return "risk_on"

        return "neutral"

    def calculate_event_proximity(
        self,
        hours_to_next_event: float,
        event_impact: str,
    ) -> float:
        """
        Calculate macro event proximity score.

        Args:
            hours_to_next_event: Hours until next macro event
            event_impact: "high", "medium", "low", "none"

        Returns:
            Score from 0.0 (no event) to 1.0 (imminent high impact)
        """
        if event_impact == "none":
            return 0.0

        # Base score from impact
        impact_scores = {"low": 0.2, "medium": 0.5, "high": 0.8}

        # Time decay
        if hours_to_next_event <= 1:
            time_factor = 1.0
        elif hours_to_next_event <= 6:
            time_factor = 0.8
        elif hours_to_next_event <= 12:
            time_factor = 0.6
        elif hours_to_next_event <= 24:
            time_factor = 0.4
        elif hours_to_next_event <= 48:
            time_factor = 0.2
        else:
            return 0.0

        return impact_scores.get(event_impact, 0.5) * time_factor

    def build(
        self,
        btc_closes: List[float],
        dxy_closes: List[float],
        spy_closes: List[float],
        vix_level: float,
        fear_greed_index: int,
        hours_to_next_event: float = 999.0,
        event_impact: str = "none",
    ) -> MacroFeatures:
        """
        Build all macro features.

        Args:
            btc_closes: BTC price series
            dxy_closes: DXY price series
            spy_closes: SPY price series
            vix_level: Current VIX level
            fear_greed_index: 0-100 index
            hours_to_next_event: Hours until next macro event
            event_impact: "high", "medium", "low", "none"

        Returns:
            MacroFeatures with all calculated values
        """
        correlations = self.build_rolling_correlations(btc_closes, dxy_closes, spy_closes)

        vix_signal = self.calculate_vix_signal(vix_level)
        macro_regime = self.calculate_macro_regime(vix_level, fear_greed_index, correlations["btc_dxy_corr_4h"])
        event_score = self.calculate_event_proximity(hours_to_next_event, event_impact)

        return MacroFeatures(
            btc_dxy_corr_4h=correlations["btc_dxy_corr_4h"],
            btc_spy_corr_4h=correlations["btc_spy_corr_4h"],
            btc_vix_corr_4h=0.0,  # Would need VIX price series
            dxy_corr_4h=correlations["btc_dxy_corr_4h"],
            spy_corr_4h=correlations["btc_spy_corr_4h"],
            vix_level=vix_level,
            vix_signal=vix_signal,
            macro_event_proximity_score=round(event_score, 3),
            macro_regime=macro_regime,
            updated_at_ms=int(__import__('time').time() * 1000),
        )

    def build_from_timeseal(self, timeseal) -> MacroFeatures:
        """Convenience method to build from TimeSeal dataclass."""
        # Get price series from historical data (placeholder)
        # In production, query OHLCV from database
        btc_closes = [timeseal.bybit_price] * 100  # Placeholder
        dxy_closes = [100.0] * 100  # Placeholder
        spy_closes = [500.0] * 100  # Placeholder

        return self.build(
            btc_closes=btc_closes,
            dxy_closes=dxy_closes,
            spy_closes=spy_closes,
            vix_level=timeseal.vix_level,
            fear_greed_index=timeseal.fear_greed_index,
            hours_to_next_event=999.0,
            event_impact="none",
        )
