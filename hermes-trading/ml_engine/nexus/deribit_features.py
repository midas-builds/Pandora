"""
Deribit Feature Integrator

Extracts ML features from Deribit options data:
- put_call_ratio (P/C)
- max_pain_usd
- implied_volatility_30d
- total_put_oi, total_call_oi
- Signal classification

Rules for signal classification:
  PC_VETO    = 2.5   # veto BUY if P/C > 2.5 with price rising
  PC_WARNING = 2.0   # reduce BUY confidence by 15%
  PC_GREED   = 0.70  # exuberance, caution for LONG
  PC_CAPITUL = 1.5   # possible capitulation with price falling, boost contrarian BUY
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Any
import logging

logger = logging.getLogger(__name__)


@dataclass
class DeribitFeatures:
    """Features extracted from Deribit data."""
    put_call_ratio: float
    max_pain_usd: float
    iv_30d: float
    total_put_oi: float
    total_call_oi: float
    signal: str  # "hedge_detected", "bearish_hedge", "exuberance", "capitulation", "neutral"
    veto_active: bool
    signal_strength: float  # 0.0 to 1.0


class DeribitFeatureIntegrator:
    """
    Integrates Deribit options data into trading signals.

    Uses P/C ratio and price trend to determine market sentiment
    and potential veto conditions.
    """

    # Thresholds for signal classification
    PC_VETO = 2.5    # veto BUY if P/C > 2.5 with price rising
    PC_WARNING = 2.0  # reduce BUY confidence by 15%
    PC_GREED = 0.70   # exuberance, caution for LONG
    PC_CAPITUL = 1.5  # possible capitulation with price falling

    def extract_features(self, deribit_data: Dict[str, Any], price_trend: str) -> DeribitFeatures:
        """
        Extract Deribit features from raw data.

        Args:
            deribit_data: Raw Deribit API response
            price_trend: "up", "down", or "neutral"

        Returns:
            DeribitFeatures with all calculated fields
        """
        # Extract P/C ratio
        pc = deribit_data.get("btc_put_call_ratio", 1.0)
        if pc <= 0:
            pc = 1.0  # Default to neutral if invalid

        # Extract other metrics
        max_pain = deribit_data.get("btc_max_pain_usd", 0.0)
        iv_30d = deribit_data.get("btc_iv_30d", 0.0)
        total_put_oi = deribit_data.get("total_put_oi", 0.0)
        total_call_oi = deribit_data.get("total_call_oi", 0.0)

        # Determine signal based on P/C ratio and price trend
        signal = self._determine_signal(pc, price_trend)
        veto_active = (pc > self.PC_VETO and price_trend == "up")

        # Calculate signal strength (0.0 to 1.0)
        signal_strength = self._calculate_signal_strength(pc, price_trend)

        return DeribitFeatures(
            put_call_ratio=round(pc, 3),
            max_pain_usd=round(max_pain, 2),
            iv_30d=round(iv_30d, 2),
            total_put_oi=round(total_put_oi, 2),
            total_call_oi=round(total_call_oi, 2),
            signal=signal,
            veto_active=veto_active,
            signal_strength=round(signal_strength, 3),
        )

    def _determine_signal(self, pc: float, price_trend: str) -> str:
        """
        Determine Deribit signal based on P/C ratio and price trend.

        Rules:
          - PC > 2.5 AND price up -> "hedge_detected" (veto BUY)
          - PC > 2.0 -> "bearish_hedge"
          - PC < 0.70 -> "exuberance"
          - PC > 1.5 AND price down -> "capitulation"
          - Otherwise -> "neutral"
        """
        if pc > self.PC_VETO and price_trend == "up":
            return "hedge_detected"
        elif pc > self.PC_WARNING:
            return "bearish_hedge"
        elif pc < self.PC_GREED:
            return "exuberance"
        elif pc > self.PC_CAPITUL and price_trend == "down":
            return "capitulation"
        else:
            return "neutral"

    def _calculate_signal_strength(self, pc: float, price_trend: str) -> float:
        """
        Calculate signal strength (0.0 to 1.0).

        Stronger signals when:
          - P/C ratio is far from 1.0
          - Signal matches price trend direction
        """
        # Distance from neutral (1.0)
        distance_from_neutral = abs(pc - 1.0)

        # Match factor: 1.0 if signal matches trend, 0.5 otherwise
        signal = self._determine_signal(pc, price_trend)
        trend_match = 1.0

        if signal == "exuberance" and price_trend == "up":
            trend_match = 1.0
        elif signal == "capitulation" and price_trend == "down":
            trend_match = 1.0
        elif signal == "bearish_hedge" and price_trend == "down":
            trend_match = 1.0
        elif signal == "hedge_detected" and price_trend == "up":
            trend_match = 1.0
        else:
            trend_match = 0.5

        # Combine factors
        strength = min(1.0, distance_from_neutral * 0.5) * trend_match
        return strength

    def get_confidence_modifier(self, features: DeribitFeatures) -> float:
        """
        Get confidence modifier based on Deribit features.

        Returns:
            Modifier to apply to trading confidence (e.g., -0.15)
        """
        if features.veto_active:
            return -1.0  # Block trade

        if features.signal == "bearish_hedge":
            return -0.15
        elif features.signal == "exuberance":
            return -0.10
        elif features.signal == "capitulation":
            return 0.10
        elif features.signal == "hedge_detected":
            return -0.20

        return 0.0

    def check_veto(self, features: DeribitFeatures, side: str) -> bool:
        """
        Check if Deribit data should veto a trade.

        Args:
            features: DeribitFeatures from extract_features
            side: "BUY" or "SELL"

        Returns:
            True if trade should be vetoed
        """
        if not features.veto_active:
            return False

        # Veto BUY if P/C > 2.5 and price rising
        if side == "BUY" and features.signal == "hedge_detected":
            return True

        return False

    def extract_from_timeseal(self, timeseal) -> DeribitFeatures:
        """Convenience method to extract from TimeSeal dataclass."""
        # Get price trend from regime
        price_trend = "neutral"
        if hasattr(timeseal, 'regime'):
            if 'up' in timeseal.regime.lower():
                price_trend = "up"
            elif 'down' in timeseal.regime.lower():
                price_trend = "down"

        deribit_data = {
            "btc_put_call_ratio": timeseal.deribit_put_call_ratio,
            "btc_max_pain_usd": timeseal.deribit_max_pain_usd,
            "btc_iv_30d": timeseal.deribit_iv_30d,
            "total_put_oi": timeseal.deribit_total_put_oi,
            "total_call_oi": timeseal.deribit_total_call_oi,
        }

        return self.extract_features(deribit_data, price_trend)
