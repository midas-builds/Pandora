"""
Correlation Confidence Modifier — 5 rules for confidence adjustment.

Rules:
  R1: BTC BUY + ETH/BTC rising + corr_4h>0.80 → modifier +0.08
  R2: BTC BUY + ETH falling + corr_1h>0.70 → modifier -0.15
  R3: SOL BUY + BTC confirmed uptrend + beta>1.2 → modifier +0.10
  R4: ETH/SOL BUY + BTC dominance +0.5% in 1h → modifier -0.12
  R5: corr>0.95 all pairs (crisis) → modifier -0.25

Returns: (modifier: float, reason: str)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple
import logging

logger = logging.getLogger(__name__)


@dataclass
class CorrelationContext:
    """Context for correlation confidence modification."""
    symbol: str
    side: str  # "BUY" or "SELL"
    btc_eth_corr_4h: float = 0.0
    btc_eth_corr_1h: float = 0.0
    eth_btc_ratio_slope: float = 0.0
    sol_btc_beta_24h: float = 1.0
    btc_dominance_pct: float = 50.0
    btc_dominance_delta_1h: float = 0.0
    btc_trend: str = "neutral"  # "up", "down", "neutral"


class CorrelationConfidenceModifier:
    """
    Modifies trading confidence based on cross-asset correlations.

    The correlation modifier captures inter-market dependencies that
    affect trade success probability.
    """

    # Rule thresholds
    CORR_HIGH_4H = 0.80
    CORR_HIGH_1H = 0.70
    CORR_CRISIS = 0.95
    DOMINANCE_SPIKE = 0.5  # % in 1 hour
    BETA_HIGH = 1.2

    def compute(self, ctx: CorrelationContext) -> Tuple[float, str]:
        """
        Compute confidence modifier based on correlation rules.

        Args:
            ctx: CorrelationContext with all required fields

        Returns:
            (modifier: float, reason: str)
        """
        modifier = 0.0
        reasons = []

        symbol = ctx.symbol.upper()
        side = ctx.side.upper()

        # ── R5: Crisis correlation (highest priority) ─────────────────────────────
        if ctx.btc_eth_corr_4h > self.CORR_CRISIS:
            modifier -= 0.25
            reasons.append("R5:crisis_correlation")
            logger.warning(f"Crisis correlation detected: btc_eth_corr_4h={ctx.btc_eth_corr_4h:.3f}")
            return modifier, "; ".join(reasons)

        # ── R1: BTC BUY with ETH/BTC rising and high correlation ───────────────────
        if symbol == "BTCUSDT" and side == "BUY":
            eth_btc_rising = ctx.eth_btc_ratio_slope > 0
            if eth_btc_rising and ctx.btc_eth_corr_4h > self.CORR_HIGH_4H:
                modifier += 0.08
                reasons.append("R1:btc_buy_ethbtc_rising_corr_high")

        # ── R2: BTC BUY with ETH falling and high short-term correlation ───────────
        if symbol == "BTCUSDT" and side == "BUY":
            eth_falling = ctx.eth_btc_ratio_slope < 0
            if eth_falling and ctx.btc_eth_corr_1h > self.CORR_HIGH_1H:
                modifier -= 0.15
                reasons.append("R2:btc_buy_eth_falling_corr_1h_high")

        # ── R3: SOL BUY with BTC uptrend and high beta ─────────────────────────────
        if symbol == "SOLUSDT" and side == "BUY":
            btc_uptrend = ctx.btc_trend == "up"
            if btc_uptrend and ctx.sol_btc_beta_24h > self.BETA_HIGH:
                modifier += 0.10
                reasons.append("R3:sol_buy_btc_up_beta_high")

        # ── R4: ETH/SOL BUY with rising BTC dominance ─────────────────────────────
        if symbol in ("ETHUSDT", "SOLUSDT") and side == "BUY":
            if ctx.btc_dominance_delta_1h > self.DOMINANCE_SPIKE:
                modifier -= 0.12
                reasons.append("R4:alt_buy_btc_dominance_rising")

        # ── Additional checks ─────────────────────────────────────────────────────
        if symbol in ("ETHUSDT", "SOLUSDT") and ctx.btc_eth_corr_4h < -0.30:
            modifier -= 0.10
            reasons.append("negative_btc_eth_correlation")

        if modifier != 0:
            logger.info(
                f"Correlation modifier: {modifier:+.3f} for {symbol} {side} | "
                f"reasons: {'; '.join(reasons)}"
            )

        return modifier, "; ".join(reasons) if reasons else "no_modification"

    def compute_from_timeseal(self, timeseal) -> Tuple[float, str]:
        """
        Convenience method to compute from TimeSeal dataclass.
        """
        btc_trend = "neutral"
        if hasattr(timeseal, 'regime'):
            if 'up' in timeseal.regime.lower():
                btc_trend = "up"
            elif 'down' in timeseal.regime.lower():
                btc_trend = "down"

        ctx = CorrelationContext(
            symbol=timeseal.symbol,
            side=timeseal.side,
            btc_eth_corr_4h=timeseal.btc_eth_corr_4h,
            btc_eth_corr_1h=timeseal.btc_eth_corr_1h,
            eth_btc_ratio_slope=timeseal.eth_btc_ratio_slope,
            sol_btc_beta_24h=timeseal.sol_btc_beta_24h,
            btc_dominance_pct=timeseal.btc_dominance_pct,
            btc_dominance_delta_1h=timeseal.btc_dominance_delta_1h,
            btc_trend=btc_trend,
        )

        return self.compute(ctx)
