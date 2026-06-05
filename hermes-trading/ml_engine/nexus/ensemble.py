"""
Ensemble Model — LightGBM + XGBoost + RandomForest with calibration.

Combines predictions via Platt Scaling + Isotonic Regression.
Outputs bull_probability in [0, 1] and uncertainty estimate.

Publishes field ml_briefing to TimeSeal (only for Hermes, NOT for Technical Sub-Agent).
"""

from __future__ import annotations

import logging
import math
import random
from typing import Dict, Any, Optional, List
from dataclasses import dataclass
import time

logger = logging.getLogger(__name__)


@dataclass
class ModelPrediction:
    """Prediction from a single model."""
    model_name: str
    bull_prob: float
    confidence: float
    latency_ms: int


class EnsembleModel:
    """
    Ensemble of LightGBM + XGBoost + RandomForest with calibration.

    Uses Platt Scaling for probability calibration and
    Isotonic Regression for bias correction.
    """

    def __init__(self):
        self.models: List[str] = ["lightgbm", "xgboost", "randomforest"]
        self.weights: Dict[str, float] = {
            "lightgbm": 0.4,
            "xgboost": 0.35,
            "randomforest": 0.25,
        }
        self._platt_params = {"a": 1.0, "b": 0.0}  # Simplified Platt scaling
        self._isotonic_bias = 0.0

    async def predict(self, features: Dict[str, Any]) -> Dict[str, Any]:
        """
        Run ensemble prediction.

        Args:
            features: Feature dictionary from FeatureBuilder

        Returns:
            {
                "bull_prob": float,
                "bear_prob": float,
                "confidence": float,
                "direction": str,
                "ml_briefing": str,
                "ensemble_std": float,
                "latency_ms": int
            }
        """
        start_time = time.time()

        # Get individual model predictions (simulated)
        predictions = await self._get_model_predictions(features)

        # Calibrate probabilities using Platt scaling
        calibrated = self._platt_scale(predictions)

        # Weighted average
        bull_prob = sum(p.bull_prob * self.weights[p.model_name] for p in calibrated)
        bear_prob = 1.0 - bull_prob

        # Calculate ensemble uncertainty (std dev)
        ensemble_std = self._calculate_std(calibrated, bull_prob)

        # Apply isotonic bias correction (subtract bias to correct it)
        bull_prob = max(0.0, min(1.0, bull_prob - self._isotonic_bias))
        bear_prob = 1.0 - bull_prob

        # Direction decision
        direction = "BUY" if bull_prob > 0.55 else ("SELL" if bear_prob > 0.55 else "NEUTRAL")
        confidence = max(bull_prob, bear_prob)

        latency_ms = int((time.time() - start_time) * 1000)

        # Build ml_briefing (for Hermes only, NOT for Technical Sub-Agent)
        ml_briefing = self._build_ml_briefing(predictions, calibrated, direction, confidence)

        return {
            "bull_prob": round(bull_prob, 4),
            "bear_prob": round(bear_prob, 4),
            "confidence": round(confidence, 4),
            "direction": direction,
            "ml_briefing": ml_briefing,
            "ensemble_std": round(ensemble_std, 4),
            "latency_ms": latency_ms,
        }

    async def _get_model_predictions(self, features: Dict[str, Any]) -> List[ModelPrediction]:
        """Get predictions from all models (simulated)."""
        predictions = []

        for model_name in self.models:
            start = time.time()

            # Simulate model inference based on features
            # In production, this would call actual model.predict()
            base_prob = self._simulate_model_inference(model_name, features)

            latency_ms = int((time.time() - start) * 1000)
            confidence = 0.75 if latency_ms < 100 else 0.65

            predictions.append(ModelPrediction(
                model_name=model_name,
                bull_prob=base_prob,
                confidence=confidence,
                latency_ms=latency_ms,
            ))

        return predictions

    def _simulate_model_inference(self, model_name: str, features: Dict[str, Any]) -> float:
        """Simulate model inference (replace with real model.predict())."""
        # Base probability from regime confidence
        regime_conf = features.get("regime_confidence", 0.5)
        direction_prob_up = features.get("direction_prob_up", 0.5)

        # Add model-specific bias
        bias = {
            "lightgbm": 0.02,
            "xgboost": -0.01,
            "randomforest": 0.01,
        }.get(model_name, 0.0)

        # Combine signals
        base = 0.5 * regime_conf + 0.5 * direction_prob_up

        # Add noise
        noise = random.gauss(0, 0.05)

        return max(0.0, min(1.0, base + bias + noise))

    def _platt_scale(self, predictions: List[ModelPrediction]) -> List[ModelPrediction]:
        """Apply Platt scaling to calibrate probabilities.

        Standard Platt scaling: P_calibrated = 1 / (1 + exp(-(a * logit(P_raw) + b)))
        With a=1.0, b=0.0 this is an identity through logit→sigmoid.
        After calibration data is collected, a and b are fitted via logistic regression.
        """
        a = self._platt_params["a"]
        b = self._platt_params["b"]

        calibrated = []
        for p in predictions:
            raw = p.bull_prob
            # Clamp to avoid log(0) or log(inf)
            raw = max(0.001, min(0.999, raw))
            # Convert to log-odds, apply linear transform, convert back
            logit = math.log(raw / (1.0 - raw))
            cal = 1.0 / (1.0 + math.exp(-(a * logit + b)))
            calibrated.append(ModelPrediction(
                model_name=p.model_name,
                bull_prob=cal,
                confidence=p.confidence,
                latency_ms=p.latency_ms,
            ))

        return calibrated

    def _calculate_std(self, predictions: List[ModelPrediction], mean: float) -> float:
        """Calculate standard deviation of predictions."""
        if len(predictions) < 2:
            return 0.0

        variance = sum((p.bull_prob - mean) ** 2 for p in predictions) / len(predictions)
        return variance ** 0.5

    def _build_ml_briefing(self, predictions: List[ModelPrediction],
                          calibrated: List[ModelPrediction],
                          direction: str, confidence: float) -> str:
        """Build ml_briefing string for Hermes (NOT for Technical Sub-Agent)."""
        parts = []

        # Model agreement
        probs = [p.bull_prob for p in calibrated]
        agreement = max(probs) - min(probs)
        if agreement < 0.1:
            parts.append("Strong consensus")
        elif agreement < 0.2:
            parts.append("Moderate consensus")
        else:
            parts.append("Mixed signals")

        # Direction
        parts.append(f"Direction: {direction}")

        # Confidence
        parts.append(f"Confidence: {confidence:.1%}")

        # Model breakdown
        model_strs = [f"{p.model_name}={p.bull_prob:.2f}" for p in calibrated]
        parts.append(f"Models: {', '.join(model_strs)}")

        return "; ".join(parts)

    def update_calibration(self, actual_labels: List[int], predicted_probs: List[float]) -> None:
        """
        Update Platt scaling parameters based on calibration data.

        Args:
            actual_labels: 1 for bull, 0 for bear
            predicted_probs: Predicted bull probabilities
        """
        # Simplified calibration update
        # In production, use proper logistic regression
        if len(actual_labels) < 10:
            return

        # Recalculate simple mean bias
        errors = [p - a for p, a in zip(predicted_probs, actual_labels)]
        self._isotonic_bias = sum(errors) / len(errors) * 0.5

        logger.info(f"Updated isotonic bias: {self._isotonic_bias:+.4f}")
