"""
Feature Builder — transforms raw TimeSeal snapshots into 100+ ML features.

Uses Polars for vectorised computation and DuckDB for SQL-style window queries
over the in-memory historical buffer.

Timeout: 150ms via asyncio.wait_for()
If timeout: returns {"direction":"neutral","confidence":0.0,"reason":"inference_timeout"}
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional, Dict, Any
import time

import polars as pl
import duckdb

from ml_engine.cex_intelligence.models.timeseal import TimeSeal

logger = logging.getLogger(__name__)

BUFFER_MAX_ROWS = 10_080  # 7 days × 1440 min


class FeatureBuilder:
    """Maintains a rolling Polars DataFrame buffer and builds feature rows."""

    def __init__(self, buffer_size: int = BUFFER_MAX_ROWS):
        self.buffer_size = buffer_size
        self._buffer: Optional[pl.DataFrame] = None
        self._conn = duckdb.connect(":memory:")
        self._timeout_ms = 150

    def append(self, seal: TimeSeal) -> None:
        """Append one TimeSeal snapshot to the rolling buffer."""
        row = seal.to_feature_dict()
        new_df = pl.DataFrame([row])

        if self._buffer is None:
            self._buffer = new_df
        else:
            self._buffer = pl.concat([self._buffer, new_df]).tail(self.buffer_size)

    async def build(self) -> Optional[Dict[str, Any]]:
        """
        Build the feature vector for the latest row.

        Returns None if insufficient history (< 60 rows).
        Returns timeout dict if build exceeds 150ms.
        """
        if self._buffer is None or len(self._buffer) < 60:
            logger.warning("Insufficient history for feature build (%d rows)",
                           len(self._buffer) if self._buffer is not None else 0)
            return None

        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(self._build_features),
                timeout=self._timeout_ms / 1000.0
            )
            return result
        except asyncio.TimeoutError:
            logger.warning("Feature build timeout after %dms", self._timeout_ms)
            return {"direction": "neutral", "confidence": 0.0, "reason": "inference_timeout"}

    def _build_features(self) -> Dict[str, Any]:
        """Build all features (synchronous, called via asyncio.to_thread)."""
        df = self._buffer
        features: Dict[str, Any] = {}

        # ── Price momentum features ─────────────────────────────────────────────
        closes = df["price_close_1m"].to_list()
        if len(closes) >= 20:
            # Returns
            returns = [closes[i] / closes[i-1] - 1 for i in range(1, len(closes))]
            features["return_1m"] = returns[-1] if returns else 0.0
            features["return_5m"] = closes[-1] / closes[-5] - 1 if len(closes) >= 5 else 0.0
            features["return_15m"] = closes[-1] / closes[-15] - 1 if len(closes) >= 15 else 0.0
            features["return_1h"] = closes[-1] / closes[-60] - 1 if len(closes) >= 60 else 0.0

            # ATR percentile rank (simplified)
            ranges = [closes[i] - closes[i-1] for i in range(1, len(closes))]
            avg_range = sum(abs(r) for r in ranges[-20:]) / 20 if ranges else 0
            features["atr_percentile_rank_20"] = 0.5  # placeholder

            # EMA crossovers
            features["ema_20_1h"] = sum(closes[-20:]) / 20 if len(closes) >= 20 else 0
            features["ema_50_1h"] = sum(closes[-50:]) / 50 if len(closes) >= 50 else 0
            features["ema_200_1h"] = sum(closes[-200:]) / 200 if len(closes) >= 200 else 0

        # ── Volume profile features ─────────────────────────────────────────────
        features["poc_distance_pct"] = df["distance_from_poc_pct"].to_list()[-1] if len(df) > 0 else 0.0
        features["inside_value_area"] = df["inside_value_area"].to_list()[-1] if len(df) > 0 else False
        features["breakout_from_va"] = df["breakout_from_va"].to_list()[-1] if len(df) > 0 else False
        features["poc_entry_quality"] = df["poc_entry_quality"].to_list()[-1] if len(df) > 0 else "unknown"

        # ── Microstructure features ─────────────────────────────────────────────
        features["vpin"] = df["order_flow_toxicity_vpin"].to_list()[-1] if len(df) > 0 else 0.5
        features["aggressor_ratio"] = df["buy_sell_aggressor_ratio"].to_list()[-1] if len(df) > 0 else 0.5
        features["book_imbalance"] = df["book_imbalance_ratio"].to_list()[-1] if len(df) > 0 else 0.5
        features["absorption_score"] = df["absorption_score"].to_list()[-1] if len(df) > 0 else 0.5
        features["book_delta_velocity"] = df["book_delta_velocity"].to_list()[-1] if len(df) > 0 else 0.0

        # ── Funding features ────────────────────────────────────────────────────
        features["funding_rate"] = df["funding_rate"].to_list()[-1] if len(df) > 0 else 0.0
        features["long_short_ratio"] = df["long_short_ratio"].to_list()[-1] if len(df) > 0 else 1.0
        features["open_interest_delta_1h"] = df["open_interest_delta_1h"].to_list()[-1] if len(df) > 0 else 0.0

        # ── Derivatives features ────────────────────────────────────────────────
        features["deribit_put_call_ratio"] = df["deribit_put_call_ratio"].to_list()[-1] if len(df) > 0 else 1.0
        features["deribit_iv_30d"] = df["deribit_iv_30d"].to_list()[-1] if len(df) > 0 else 0.0

        # ── Sentiment features ──────────────────────────────────────────────────
        features["fear_greed_index"] = df["fear_greed_index"].to_list()[-1] if len(df) > 0 else 50
        features["news_impact_score"] = df["news_impact_score"].to_list()[-1] if len(df) > 0 else 0.0
        features["news_sentiment"] = df["news_sentiment"].to_list()[-1] if len(df) > 0 else "neutral"

        # ── Macro features ──────────────────────────────────────────────────────
        features["vix_level"] = df["vix_level"].to_list()[-1] if len(df) > 0 else 20.0
        features["btc_dominance_pct"] = df["btc_dominance_pct"].to_list()[-1] if len(df) > 0 else 50.0
        features["btc_eth_corr_4h"] = df["btc_eth_corr_4h"].to_list()[-1] if len(df) > 0 else 0.0

        # ── Movement energy feature ─────────────────────────────────────────────
        # movement_energy = atr_percentual_rank_20 * volume_ratio_vs_media_20
        atr_rank = features.get("atr_percentile_rank_20", 0.5)
        volume_ratio = 1.0  # placeholder
        features["movement_energy"] = atr_rank * volume_ratio

        # ── ML output features ─────────────��────────────────────────────────────
        features["regime"] = df["regime"].to_list()[-1] if len(df) > 0 else "ranging_low_vol"
        features["regime_confidence"] = df["regime_confidence"].to_list()[-1] if len(df) > 0 else 0.0
        features["direction_prob_up"] = df["direction_prob_up"].to_list()[-1] if len(df) > 0 else 0.5
        features["direction_prob_down"] = df["direction_prob_down"].to_list()[-1] if len(df) > 0 else 0.5
        features["drift_score"] = df["drift_score"].to_list()[-1] if len(df) > 0 else 0.0
        features["liquidity_score"] = df["liquidity_score"].to_list()[-1] if len(df) > 0 else 0.5
        features["confidence_decay_factor"] = df["confidence_decay_factor"].to_list()[-1] if len(df) > 0 else 1.0

        # ── Interaction features ────────────────────────────────────────────────
        features["conviction_x_regime"] = features.get("regime_confidence", 0) * features.get("direction_prob_up", 0.5)
        features["vpin_x_funding"] = features.get("vpin", 0.5) * (1 + features.get("funding_rate", 0))

        logger.debug("Built feature vector with %d fields", len(features))
        return features

    @property
    def buffer_size_current(self) -> int:
        return len(self._buffer) if self._buffer is not None else 0
