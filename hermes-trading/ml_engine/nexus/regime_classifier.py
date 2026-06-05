"""
Regime Classifier — 8 market regimes with Redis guardrails publishing.

Regimes:
  - trending_up_strong
  - trending_down_strong
  - ranging_low_vol
  - ranging_high_vol
  - risk_on
  - risk_off
  - volatile
  - systemic_risk

Publishes to Redis Hash: hermes:regime_guardrails (TTL 15min)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Any, Optional, Tuple
import time
import logging

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════════════════════
# REGIME LIMITS
# ═══════════════════════════════════════════════════════════════════════════════

REGIME_LIMITS: Dict[str, Dict[str, Any]] = {
    "trending_up_strong": {
        "max_leverage": 8,
        "max_position_size_pct": 2.0,
        "max_total_exposure_pct": 12.0,
        "allow_trading": True,
    },
    "trending_down_strong": {
        "max_leverage": 8,
        "max_position_size_pct": 2.0,
        "max_total_exposure_pct": 12.0,
        "allow_trading": True,
    },
    "ranging_low_vol": {
        "max_leverage": 3,
        "max_position_size_pct": 1.0,
        "max_total_exposure_pct": 6.0,
        "allow_trading": True,
    },
    "ranging_high_vol": {
        "max_leverage": 2,
        "max_position_size_pct": 0.8,
        "max_total_exposure_pct": 5.0,
        "allow_trading": True,
    },
    "risk_on": {
        "max_leverage": 6,
        "max_position_size_pct": 1.5,
        "max_total_exposure_pct": 10.0,
        "allow_trading": True,
    },
    "risk_off": {
        "max_leverage": 2,
        "max_position_size_pct": 1.0,
        "max_total_exposure_pct": 5.0,
        "allow_trading": True,
    },
    "volatile": {
        "max_leverage": 0,
        "max_position_size_pct": 0.0,
        "max_total_exposure_pct": 0.0,
        "allow_trading": False,
    },
    "systemic_risk": {
        "max_leverage": 0,
        "max_position_size_pct": 0.0,
        "max_total_exposure_pct": 0.0,
        "allow_trading": False,
    },
}


@dataclass
class RegimeGuardrails:
    """Guardrails for a specific regime."""
    regime: str
    regime_confidence: float
    max_leverage: int
    max_position_size_pct: float
    max_total_exposure_pct: float
    allow_trading: bool
    updated_at_ms: int


class RegimeClassifier:
    """
    Classifies market regime and publishes guardrails to Redis.

    The classification is based on:
      - Price momentum (trending vs ranging)
      - Volatility (ATR percentile)
      - Volume profile
      - Macro sentiment (risk_on vs risk_off)
    """

    REDIS_KEY = "hermes:regime_guardrails"
    TTL_SECONDS = 900  # 15 minutes

    def __init__(self, redis_client=None):
        self.redis = redis_client
        self._last_regime: str = "ranging_low_vol"
        self._last_confidence: float = 0.0

    async def classify(
        self,
        symbol: str,
        ohlcv_data: Dict[str, Any],
        macro_context: Optional[Dict[str, Any]] = None,
    ) -> Tuple[str, float]:
        """
        Classify current market regime.

        Args:
            symbol: Trading symbol (e.g., "BTCUSDT")
            ohlcv_data: Dict with price/volume data
            macro_context: Optional macro indicators

        Returns:
            (regime: str, confidence: float)
        """
        close = ohlcv_data.get("close", 0.0)
        atr_pct = ohlcv_data.get("atr_pct", 0.0)
        atr_rank = ohlcv_data.get("atr_rank", 0.5)
        volume_ratio = ohlcv_data.get("volume_ratio", 1.0)
        momentum_1h = ohlcv_data.get("momentum_1h", 0.0)
        momentum_4h = ohlcv_data.get("momentum_4h", 0.0)

        fear_greed = 50
        vix = 20.0
        if macro_context:
            fear_greed = macro_context.get("fear_greed_index", 50)
            vix = macro_context.get("vix_level", 20.0)

        regime = "ranging_low_vol"
        confidence = 0.5

        # Check for systemic risk (extreme conditions)
        if vix > 40 or fear_greed < 15:
            regime = "systemic_risk"
            confidence = 0.85
        elif atr_rank > 0.95 and volume_ratio > 2.0:
            regime = "volatile"
            confidence = 0.80
        elif momentum_4h > 5.0 and atr_rank < 0.7:
            regime = "trending_up_strong"
            confidence = min(0.75 + abs(momentum_4h) / 20, 0.95)
        elif momentum_4h < -5.0 and atr_rank < 0.7:
            regime = "trending_down_strong"
            confidence = min(0.75 + abs(momentum_4h) / 20, 0.95)
        elif momentum_1h > 2.0 and fear_greed > 60:
            regime = "risk_on"
            confidence = 0.65
        elif momentum_1h < -2.0 or fear_greed < 35:
            regime = "risk_off"
            confidence = 0.65
        elif atr_rank > 0.7:
            regime = "ranging_high_vol"
            confidence = 0.55
        else:
            regime = "ranging_low_vol"
            confidence = 0.50

        self._last_regime = regime
        self._last_confidence = confidence

        logger.info(
            f"Regime classified: {regime} (confidence={confidence:.2f}) for {symbol}"
        )

        return regime, confidence

    async def publish_guardrails(
        self,
        regime: str,
        confidence: float,
    ) -> RegimeGuardrails:
        """
        Publish regime guardrails to Redis Hash with 15min TTL.
        """
        limits = REGIME_LIMITS.get(regime, REGIME_LIMITS["ranging_low_vol"])

        guardrails = RegimeGuardrails(
            regime=regime,
            regime_confidence=confidence,
            max_leverage=limits["max_leverage"],
            max_position_size_pct=limits["max_position_size_pct"],
            max_total_exposure_pct=limits["max_total_exposure_pct"],
            allow_trading=limits["allow_trading"],
            updated_at_ms=int(time.time() * 1000),
        )

        if self.redis:
            data = {
                "regime": guardrails.regime,
                "regime_confidence": str(guardrails.regime_confidence),
                "max_leverage": str(guardrails.max_leverage),
                "max_position_size_pct": str(guardrails.max_position_size_pct),
                "max_total_exposure_pct": str(guardrails.max_total_exposure_pct),
                "allow_trading": "1" if guardrails.allow_trading else "0",
                "updated_at_ms": str(guardrails.updated_at_ms),
            }

            await self.redis.hset(self.REDIS_KEY, mapping=data)
            await self.redis.expire(self.REDIS_KEY, self.TTL_SECONDS)

            logger.info(
                f"Published guardrails: {regime} | "
                f"max_lev={guardrails.max_leverage} | "
                f"max_size={guardrails.max_position_size_pct}% | "
                f"allow={guardrails.allow_trading}"
            )

        return guardrails

    async def get_current_guardrails(self) -> Optional[RegimeGuardrails]:
        """Get current guardrails from Redis (if still valid)."""
        if not self.redis:
            return None

        data = await self.redis.hgetall(self.REDIS_KEY)
        if not data:
            return None

        return RegimeGuardrails(
            regime=data.get("regime", "ranging_low_vol"),
            regime_confidence=float(data.get("regime_confidence", 0.0)),
            max_leverage=int(data.get("max_leverage", 3)),
            max_position_size_pct=float(data.get("max_position_size_pct", 1.0)),
            max_total_exposure_pct=float(data.get("max_total_exposure_pct", 6.0)),
            allow_trading=data.get("allow_trading") == "1",
            updated_at_ms=int(data.get("updated_at_ms", 0)),
        )

    @property
    def last_regime(self) -> str:
        return self._last_regime

    @property
    def last_confidence(self) -> float:
        return self._last_confidence
