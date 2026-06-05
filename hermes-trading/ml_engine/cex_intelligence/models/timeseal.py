"""
TimeSeal — Canonical Dataclass for Hermes Trading System

This is the central data structure that flows through all 4 components:
    Rust Collector → ML Engine → TimeSeal → Redis → Hermes → Executor

11 blocks, 90+ fields, all with defaults.
Collections use field(default_factory=...).

Methods:
  - to_redis_dict()                : serialize to Redis Hash
  - from_redis_dict(cls, data)     : deserialize from Redis Hash
  - to_executor_subset()           : oracle + decision + execution + risk
  - to_technical_agent_context()   : context for Technical Sub-Agent (no ml_briefing)
  - to_sentiment_agent_context()   : context for Sentiment Sub-Agent
  - to_macro_agent_context()       : context for Macro Sub-Agent
  - to_hermes_full_prompt()        : human-readable text for Hermes LLM
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, fields, asdict
from typing import Any, Dict, List


@dataclass
class TimeSeal:
    """
    TimeSeal: 133 fields organized in 11 blocks (exceeds 90+ requirement).

    Represents the complete state of a trading signal at a point in time.
    """

    # ═══════════════════════════════════════════════════════════════════════
    # METADADOS
    # ═══════════════════════════════════════════════════════════════════════
    signal_id: str = ""
    symbol: str = ""
    timeframe: str = ""
    generated_at_ms: int = 0
    sequence_id: int = 0

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 1: oracle_snapshot
    # ═══════════════════════════════════════════════════════════════════════
    bybit_price: float = 0.0
    pyth_price: float = 0.0
    chainlink_price: float = 0.0
    pyth_confidence_interval: float = 0.0
    pyth_deviation_pct: float = 0.0
    chainlink_deviation_pct: float = 0.0
    chainlink_dev_gradient_10m: float = 0.0
    price_oracle_safe: bool = True
    conflict_score: float = 0.0
    next_funding_reset_min: int = 999
    funding_timing_risk: str = "low"  # "low"|"medium"|"high"
    session_state: str = "unknown"  # "asian"|"london"|"newyork"|"overlap"|"low_liq"
    pause_window_active: bool = False
    economic_event_near: dict = field(default_factory=dict)
    polymarket_bull_prob: float = 0.5
    polymarket_bear_prob: float = 0.5
    polymarket_sentiment_shift_1h: float = 0.0
    polymarket_diverges_price: bool = False

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 2: ml_output
    # ═══════════════════════════════════════════════════════════════════════
    regime: str = "ranging_low_vol"
    regime_confidence: float = 0.0
    direction_prob_up: float = 0.5
    direction_prob_down: float = 0.5
    movement_energy: float = 0.5
    anomaly_detected: bool = False
    drift_score: float = 0.0
    circuit_breaker_open: bool = False
    circuit_breaker_failure_count: int = 0
    liquidity_score: float = 0.5
    confidence_decay_factor: float = 1.0
    feature_stability_index: float = 1.0
    inference_latency_ms: int = 0
    model_version: str = ""
    ml_briefing: str = ""  # NÃO enviado ao Sub-Agente Técnico

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 3: volume_profile
    # ═══════════════════════════════════════════════════════════════════════
    poc_price: float = 0.0
    poc_strength: float = 0.0
    value_area_high: float = 0.0
    value_area_low: float = 0.0
    inside_value_area: bool = False
    distance_from_poc_pct: float = 0.0
    poc_relative_to_price: str = "unknown"
    breakout_from_va: bool = False
    poc_entry_quality: str = "unknown"

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 4: microstructure
    # ═══════════════════════════════════════════════════════════════════════
    order_flow_toxicity_vpin: float = 0.5
    book_imbalance_ratio: float = 0.5
    buy_sell_aggressor_ratio: float = 0.5
    whale_bid_wall_usd: float = 0.0
    whale_ask_wall_usd: float = 0.0
    expected_slippage_bps: float = 0.0
    liquidation_cluster_dist_pct: float = 0.0
    liquidation_cluster_side: str = ""
    micro_slope: float = 0.0
    absorption_score: float = 0.5
    book_delta_velocity: float = 0.0

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 5: cex_specific
    # ═══════════════════════════════════════════════════════════════════════
    funding_rate: float = 0.0
    funding_signal: str = "neutral"
    predicted_next_funding: float = 0.0
    open_interest_delta_1h: float = 0.0
    long_short_ratio: float = 1.0
    taker_buy_ratio_15m: float = 0.5
    coinglass_funding_bybit: float = 0.0
    coinglass_funding_okx: float = 0.0
    coinglass_funding_binance: float = 0.0
    coinglass_ls_ratio_agg: float = 1.0

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 6: correlation_context
    # ═══════════════════════════════════════════════════════════════════════
    btc_eth_corr_4h: float = 0.0
    btc_eth_corr_1h: float = 0.0
    eth_btc_ratio_slope: float = 0.0
    sol_btc_beta_24h: float = 1.0
    btc_dominance_pct: float = 50.0
    btc_dominance_delta_1h: float = 0.0
    correlation_confidence_modifier: float = 0.0
    correlation_risk_level: str = "normal"

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 7: macro_context
    # ═══════════════════════════════════════════════════════════════════════
    fear_greed_index: int = 50
    fear_greed_signal: str = "neutral"
    fear_greed_delta_24h: int = 0
    dxy_correlation_4h: float = 0.0
    spy_correlation_4h: float = 0.0
    vix_level: float = 20.0
    vix_signal: str = "neutral"
    glassnode_nupl: float = 0.0
    glassnode_exchange_netflow_btc: float = 0.0
    etf_flow_btc_24h_usd: float = 0.0
    whale_activity: str = "neutral"
    whale_alert_recent: bool = False
    news_impact_score: float = 0.0
    news_sentiment: str = "neutral"
    news_catalyst_near: bool = False
    top_headlines_summary: str = ""

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 8: deribit_context
    # ═══════════════════════════════════════════════════════════════════════
    deribit_put_call_ratio: float = 1.0
    deribit_max_pain_usd: float = 0.0
    deribit_iv_30d: float = 0.0
    deribit_total_put_oi: float = 0.0
    deribit_total_call_oi: float = 0.0
    deribit_signal: str = "neutral"
    deribit_veto_active: bool = False

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 9: agents_analysis
    # ═══════════════════════════════════════════════════════════════════════
    analysis_type: str = "full"
    consensus_count: int = 0
    technical_bias: str = "neutral"
    sentiment_bias: str = "neutral"
    news_impact: str = "low"
    fundamental_bias: str = "neutral"
    risk_assessment: str = "moderate"
    formatted_summary: str = ""

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 10: rag_context
    # ═══════════════════════════════════════════════════════════════════════
    similar_trades_found: int = 0
    historical_win_rate_similar: float = 0.0
    avg_pnl_similar_pct: float = 0.0
    avg_duration_similar_min: float = 0.0
    most_recent_similar_trade: str = ""
    rag_confidence_boost: float = 0.0
    autopsy_patterns_found: int = 0
    autopsy_warning: str = ""
    hardcoded_rules_applied: int = 0
    hardcoded_rules_list: list = field(default_factory=list)

    # ═══════════════════════════════════════════════════════════════════════
    # BLOCO 11: hermes_decision + execution_hints + risk_overlay
    # ═══════════════════════════════════════════════════════════════════════
    side: str = "NEUTRAL"
    confidence: float = 0.0
    entry_price: float = 0.0
    stop_loss: float = 0.0
    take_profit: float = 0.0
    rr_ratio: float = 0.0
    position_size_pct: float = 0.0
    leverage: int = 1
    tranche_split: bool = True
    tranche_1_size_pct: float = 0.60
    tranche_2_trigger_pct: float = 0.35
    poc_entry_quality_decision: str = ""
    reasoning: str = ""
    veto_checks_passed: list = field(default_factory=list)
    order_type: str = "POST_ONLY"
    urgency_level: str = "medium"
    split_entry: bool = True
    max_entry_slippage_bps: float = 5.0
    timeframe_threshold_ms: int = 2000
    var_score_1pct: float = 0.0
    current_daily_drawdown_pct: float = 0.0
    current_exposure_pct: float = 0.0
    correlation_adjusted_exposure_pct: float = 0.0
    max_drawdown_limit_hit: bool = False
    regime_adjusted_max_leverage: int = 3
    session_confidence_modifier: float = 1.0

    # ═══════════════════════════════════════════════════════════════════════
    # SERIALIZATION METHODS
    # ═══════════════════════════════════════════════════════════════════════

    def to_redis_dict(self) -> Dict[str, str]:
        """
        Serialize to Redis-compatible dict (all values as strings).
        Lists and dicts are JSON-encoded.
        """
        result = {}
        for f in fields(self):
            value = getattr(self, f.name)
            if isinstance(value, (list, dict)):
                result[f.name] = json.dumps(value)
            elif isinstance(value, bool):
                result[f.name] = "1" if value else "0"
            else:
                result[f.name] = str(value)
        return result

    @classmethod
    def from_redis_dict(cls, data: Dict[str, Any]) -> "TimeSeal":
        """
        Deserialize from Redis dict.
        Handles type conversion from string back to native types.
        """
        kwargs = {}

        for f in fields(cls):
            if f.name not in data:
                continue

            value = data[f.name]

            # Handle bytes from redis-py
            if isinstance(value, bytes):
                value = value.decode("utf-8")

            # Empty/None handling
            if value is None or value == "" or value == "None":
                continue

            field_type = f.type
            # Normalize type to string for comparison
            type_str = str(field_type) if not isinstance(field_type, str) else field_type

            try:
                if "int" in type_str and "List" not in type_str:
                    # Handle bool stored as "0"/"1"
                    if "bool" in type_str:
                        kwargs[f.name] = value in ("1", "True", "true", True)
                    else:
                        kwargs[f.name] = int(float(value))
                elif "float" in type_str:
                    kwargs[f.name] = float(value)
                elif "bool" in type_str:
                    kwargs[f.name] = value in ("1", "True", "true", True)
                elif "list" in type_str.lower() or "List" in type_str:
                    kwargs[f.name] = json.loads(value) if isinstance(value, str) else value
                elif "dict" in type_str.lower() or "Dict" in type_str:
                    kwargs[f.name] = json.loads(value) if isinstance(value, str) else value
                else:
                    kwargs[f.name] = str(value)
            except (ValueError, json.JSONDecodeError):
                # Skip fields that fail to parse; use default
                continue

        return cls(**kwargs)

    def to_executor_subset(self) -> Dict[str, Any]:
        """
        Subset for Rust Executor: oracle_snapshot + hermes_decision + execution_hints + risk_overlay.
        Excludes all ML internals, RAG context, and agent analysis.
        """
        return {
            # Metadados essenciais
            "signal_id": self.signal_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "generated_at_ms": self.generated_at_ms,

            # oracle_snapshot
            "bybit_price": self.bybit_price,
            "pyth_price": self.pyth_price,
            "chainlink_price": self.chainlink_price,
            "pyth_deviation_pct": self.pyth_deviation_pct,
            "chainlink_deviation_pct": self.chainlink_deviation_pct,
            "chainlink_dev_gradient_10m": self.chainlink_dev_gradient_10m,
            "price_oracle_safe": self.price_oracle_safe,
            "conflict_score": self.conflict_score,
            "next_funding_reset_min": self.next_funding_reset_min,
            "funding_timing_risk": self.funding_timing_risk,
            "session_state": self.session_state,
            "pause_window_active": self.pause_window_active,
            "economic_event_near": self.economic_event_near,

            # hermes_decision
            "side": self.side,
            "confidence": self.confidence,
            "entry_price": self.entry_price,
            "stop_loss": self.stop_loss,
            "take_profit": self.take_profit,
            "rr_ratio": self.rr_ratio,
            "position_size_pct": self.position_size_pct,
            "leverage": self.leverage,
            "reasoning": self.reasoning,
            "veto_checks_passed": self.veto_checks_passed,

            # execution_hints
            "tranche_split": self.tranche_split,
            "tranche_1_size_pct": self.tranche_1_size_pct,
            "tranche_2_trigger_pct": self.tranche_2_trigger_pct,
            "order_type": self.order_type,
            "urgency_level": self.urgency_level,
            "split_entry": self.split_entry,
            "max_entry_slippage_bps": self.max_entry_slippage_bps,
            "timeframe_threshold_ms": self.timeframe_threshold_ms,

            # risk_overlay
            "regime": self.regime,
            "var_score_1pct": self.var_score_1pct,
            "current_daily_drawdown_pct": self.current_daily_drawdown_pct,
            "current_exposure_pct": self.current_exposure_pct,
            "correlation_adjusted_exposure_pct": self.correlation_adjusted_exposure_pct,
            "max_drawdown_limit_hit": self.max_drawdown_limit_hit,
            "regime_adjusted_max_leverage": self.regime_adjusted_max_leverage,
            "session_confidence_modifier": self.session_confidence_modifier,
        }

    # ═══════════════════════════════════════════════════════════════════════
    # SUB-AGENT CONTEXTS
    # ═══════════════════════════════════════════════════════════════════════

    def to_technical_agent_context(self) -> Dict[str, Any]:
        """
        Context for Technical Sub-Agent.
        CRITICAL: Does NOT include ml_briefing — ensures Sub-Agente independence.
        """
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "price": self.bybit_price,

            # Volume Profile (Bloco 3)
            "poc_price": self.poc_price,
            "poc_strength": self.poc_strength,
            "value_area_high": self.value_area_high,
            "value_area_low": self.value_area_low,
            "inside_value_area": self.inside_value_area,
            "distance_from_poc_pct": self.distance_from_poc_pct,
            "poc_relative_to_price": self.poc_relative_to_price,
            "breakout_from_va": self.breakout_from_va,
            "poc_entry_quality": self.poc_entry_quality,

            # Microstructure (Bloco 4)
            "order_flow_toxicity_vpin": self.order_flow_toxicity_vpin,
            "book_imbalance_ratio": self.book_imbalance_ratio,
            "buy_sell_aggressor_ratio": self.buy_sell_aggressor_ratio,
            "whale_bid_wall_usd": self.whale_bid_wall_usd,
            "whale_ask_wall_usd": self.whale_ask_wall_usd,
            "expected_slippage_bps": self.expected_slippage_bps,
            "liquidation_cluster_dist_pct": self.liquidation_cluster_dist_pct,
            "liquidation_cluster_side": self.liquidation_cluster_side,
            "micro_slope": self.micro_slope,
            "absorption_score": self.absorption_score,
            "book_delta_velocity": self.book_delta_velocity,

            # Movement & session (sem expor ml_briefing)
            "movement_energy": self.movement_energy,
            "session_state": self.session_state,
        }

    def to_sentiment_agent_context(self) -> Dict[str, Any]:
        """
        Context for Sentiment Sub-Agent.
        Includes news, social, Polymarket, Deribit, whale activity.
        """
        return {
            "symbol": self.symbol,
            "price": self.bybit_price,

            # News (parte do Bloco 7)
            "news_impact_score": self.news_impact_score,
            "news_sentiment": self.news_sentiment,
            "news_catalyst_near": self.news_catalyst_near,
            "top_headlines_summary": self.top_headlines_summary,

            # Fear & Greed (parte do Bloco 7)
            "fear_greed_index": self.fear_greed_index,
            "fear_greed_signal": self.fear_greed_signal,
            "fear_greed_delta_24h": self.fear_greed_delta_24h,

            # Polymarket (parte do Bloco 1)
            "polymarket_bull_prob": self.polymarket_bull_prob,
            "polymarket_bear_prob": self.polymarket_bear_prob,
            "polymarket_sentiment_shift_1h": self.polymarket_sentiment_shift_1h,
            "polymarket_diverges_price": self.polymarket_diverges_price,

            # Deribit (Bloco 8)
            "deribit_put_call_ratio": self.deribit_put_call_ratio,
            "deribit_max_pain_usd": self.deribit_max_pain_usd,
            "deribit_iv_30d": self.deribit_iv_30d,
            "deribit_signal": self.deribit_signal,
            "deribit_veto_active": self.deribit_veto_active,

            # Whale (parte do Bloco 7)
            "whale_activity": self.whale_activity,
            "whale_alert_recent": self.whale_alert_recent,

            # Funding (Bloco 5)
            "funding_rate": self.funding_rate,
            "funding_signal": self.funding_signal,
            "long_short_ratio": self.long_short_ratio,
            "taker_buy_ratio_15m": self.taker_buy_ratio_15m,
        }

    def to_macro_agent_context(self) -> Dict[str, Any]:
        """
        Context for Macro Sub-Agent.
        Includes correlations, macro indicators, on-chain, ETF, calendar.
        """
        return {
            "symbol": self.symbol,
            "price": self.bybit_price,

            # Correlation (Bloco 6)
            "btc_eth_corr_4h": self.btc_eth_corr_4h,
            "btc_eth_corr_1h": self.btc_eth_corr_1h,
            "eth_btc_ratio_slope": self.eth_btc_ratio_slope,
            "sol_btc_beta_24h": self.sol_btc_beta_24h,
            "btc_dominance_pct": self.btc_dominance_pct,
            "btc_dominance_delta_1h": self.btc_dominance_delta_1h,
            "correlation_confidence_modifier": self.correlation_confidence_modifier,
            "correlation_risk_level": self.correlation_risk_level,

            # Tradicional / Macro (parte do Bloco 7)
            "dxy_correlation_4h": self.dxy_correlation_4h,
            "spy_correlation_4h": self.spy_correlation_4h,
            "vix_level": self.vix_level,
            "vix_signal": self.vix_signal,

            # On-chain (parte do Bloco 7)
            "glassnode_nupl": self.glassnode_nupl,
            "glassnode_exchange_netflow_btc": self.glassnode_exchange_netflow_btc,
            "etf_flow_btc_24h_usd": self.etf_flow_btc_24h_usd,

            # Session & calendário (Bloco 1)
            "session_state": self.session_state,
            "pause_window_active": self.pause_window_active,
            "economic_event_near": self.economic_event_near,
            "next_funding_reset_min": self.next_funding_reset_min,
            "funding_timing_risk": self.funding_timing_risk,
        }

    # ═══════════════════════════════════════════════════════════════════════
    # HERMES FULL PROMPT
    # ═══════════════════════════════════════════════════════════════════════

    def to_hermes_full_prompt(self) -> str:
        """
        Convert entire TimeSeal to human-readable text for Hermes LLM.
        This is the input format for the main Hermes decision agent.
        """
        lines: List[str] = []
        lines.append("═" * 75)
        lines.append(f"HERMES TRADING SIGNAL — {self.symbol} {self.timeframe}")
        lines.append(f"Signal ID: {self.signal_id}  |  Generated: {self.generated_at_ms}ms")
        lines.append("═" * 75)

        # ── PRICE & ORACLES ──
        lines.append("")
        lines.append("[PRICE & ORACLES]")
        lines.append(f"  Bybit:     ${self.bybit_price:,.2f}")
        lines.append(f"  Pyth:      ${self.pyth_price:,.2f}  (dev: {self.pyth_deviation_pct:+.2f}%, conf±${self.pyth_confidence_interval:.2f})")
        lines.append(f"  Chainlink: ${self.chainlink_price:,.2f}  (dev: {self.chainlink_deviation_pct:+.2f}%, grad10m: {self.chainlink_dev_gradient_10m:+.4f})")
        lines.append(f"  Oracle Safe: {self.price_oracle_safe}  |  Conflict Score: {self.conflict_score:.3f}")

        # ── ML REGIME ──
        lines.append("")
        lines.append("[ML REGIME & PREDICTION]")
        lines.append(f"  Regime: {self.regime}  (conf: {self.regime_confidence:.2f})")
        lines.append(f"  Direction: UP {self.direction_prob_up:.2%}  |  DOWN {self.direction_prob_down:.2%}")
        lines.append(f"  Movement Energy: {self.movement_energy:.3f}")
        lines.append(f"  Anomaly: {self.anomaly_detected}  |  Drift: {self.drift_score:.3f}")
        lines.append(f"  Circuit Breaker: {'OPEN' if self.circuit_breaker_open else 'OK'}  (fails: {self.circuit_breaker_failure_count})")
        lines.append(f"  Liquidity: {self.liquidity_score:.3f}  |  Stability: {self.feature_stability_index:.3f}")
        lines.append(f"  Confidence Decay: {self.confidence_decay_factor:.2f}x")
        lines.append(f"  Model: {self.model_version}  |  Latency: {self.inference_latency_ms}ms")
        if self.ml_briefing:
            lines.append(f"  ML Briefing: {self.ml_briefing}")

        # ── VOLUME PROFILE ──
        lines.append("")
        lines.append("[VOLUME PROFILE]")
        lines.append(f"  POC: ${self.poc_price:,.2f}  (strength: {self.poc_strength:.2f}, {self.poc_relative_to_price})")
        lines.append(f"  Value Area: ${self.value_area_low:,.2f} → ${self.value_area_high:,.2f}")
        lines.append(f"  Inside VA: {self.inside_value_area}  |  Breakout from VA: {self.breakout_from_va}")
        lines.append(f"  Distance from POC: {self.distance_from_poc_pct:+.2f}%")
        lines.append(f"  POC Entry Quality: {self.poc_entry_quality}")

        # ── MICROSTRUCTURE ──
        lines.append("")
        lines.append("[MICROSTRUCTURE]")
        lines.append(f"  VPIN (toxicity): {self.order_flow_toxicity_vpin:.3f}")
        lines.append(f"  Book Imbalance: {self.book_imbalance_ratio:.3f}  |  Aggressor: {self.buy_sell_aggressor_ratio:.3f}")
        lines.append(f"  Whale Walls: Bid ${self.whale_bid_wall_usd:,.0f}  |  Ask ${self.whale_ask_wall_usd:,.0f}")
        lines.append(f"  Expected Slippage: {self.expected_slippage_bps:.1f} bps")
        lines.append(f"  Liquidation Cluster: {self.liquidation_cluster_dist_pct:+.2f}% ({self.liquidation_cluster_side})")
        lines.append(f"  Micro Slope: {self.micro_slope:+.4f}  |  Absorption: {self.absorption_score:.3f}")
        lines.append(f"  Book Delta Velocity: {self.book_delta_velocity:+.4f}")

        # ── CEX FUNDING / OI ──
        lines.append("")
        lines.append("[FUNDING & CEX DATA]")
        lines.append(f"  Funding Rate: {self.funding_rate:+.4f}% ({self.funding_signal})")
        lines.append(f"  Predicted Next: {self.predicted_next_funding:+.4f}%")
        lines.append(f"  Next Reset: {self.next_funding_reset_min}min (risk: {self.funding_timing_risk})")
        lines.append(f"  OI Δ1h: {self.open_interest_delta_1h:+.2f}%  |  L/S Ratio: {self.long_short_ratio:.2f}")
        lines.append(f"  Taker Buy Ratio 15m: {self.taker_buy_ratio_15m:.3f}")
        lines.append(f"  Coinglass Funding: BYBIT {self.coinglass_funding_bybit:+.4f}% | OKX {self.coinglass_funding_okx:+.4f}% | BIN {self.coinglass_funding_binance:+.4f}%")
        lines.append(f"  Coinglass L/S Agg: {self.coinglass_ls_ratio_agg:.2f}")

        # ── CORRELATIONS ──
        lines.append("")
        lines.append("[CORRELATIONS]")
        lines.append(f"  BTC-ETH: 4h {self.btc_eth_corr_4h:+.3f}  |  1h {self.btc_eth_corr_1h:+.3f}")
        lines.append(f"  ETH/BTC Ratio Slope: {self.eth_btc_ratio_slope:+.4f}")
        lines.append(f"  SOL-BTC Beta 24h: {self.sol_btc_beta_24h:.2f}")
        lines.append(f"  BTC Dominance: {self.btc_dominance_pct:.2f}%  (Δ1h: {self.btc_dominance_delta_1h:+.2f}%)")
        lines.append(f"  Correlation Risk: {self.correlation_risk_level}")
        lines.append(f"  Confidence Modifier: {self.correlation_confidence_modifier:+.3f}")

        # ── MACRO ──
        lines.append("")
        lines.append("[MACRO & SENTIMENT]")
        lines.append(f"  Fear & Greed: {self.fear_greed_index} ({self.fear_greed_signal}, Δ24h: {self.fear_greed_delta_24h:+d})")
        lines.append(f"  VIX: {self.vix_level:.1f} ({self.vix_signal})")
        lines.append(f"  BTC-DXY 4h: {self.dxy_correlation_4h:+.3f}  |  BTC-SPY 4h: {self.spy_correlation_4h:+.3f}")
        lines.append(f"  Glassnode NUPL: {self.glassnode_nupl:+.3f}  |  Exchange Netflow: {self.glassnode_exchange_netflow_btc:+.2f} BTC")
        lines.append(f"  ETF Flow 24h: ${self.etf_flow_btc_24h_usd:+,.0f}")
        lines.append(f"  Whale Activity: {self.whale_activity}  |  Recent Alert: {self.whale_alert_recent}")
        lines.append(f"  News Impact: {self.news_impact_score:.2f} ({self.news_sentiment})")
        lines.append(f"  Catalyst Near: {self.news_catalyst_near}")
        if self.top_headlines_summary:
            lines.append(f"  Headlines: {self.top_headlines_summary}")

        # ── POLYMARKET ──
        lines.append("")
        lines.append("[POLYMARKET PREDICTION MARKETS]")
        lines.append(f"  Bull: {self.polymarket_bull_prob:.2%}  |  Bear: {self.polymarket_bear_prob:.2%}")
        lines.append(f"  Sentiment Shift 1h: {self.polymarket_sentiment_shift_1h:+.3f}")
        lines.append(f"  Diverges from Price: {self.polymarket_diverges_price}")

        # ── DERIBIT ──
        lines.append("")
        lines.append("[DERIBIT OPTIONS]")
        lines.append(f"  Put/Call Ratio: {self.deribit_put_call_ratio:.2f}")
        lines.append(f"  Max Pain: ${self.deribit_max_pain_usd:,.0f}")
        lines.append(f"  IV 30d: {self.deribit_iv_30d:.2f}%")
        lines.append(f"  Total Put OI: {self.deribit_total_put_oi:,.0f}  |  Total Call OI: {self.deribit_total_call_oi:,.0f}")
        lines.append(f"  Signal: {self.deribit_signal}  |  Veto Active: {self.deribit_veto_active}")

        # ── SESSION & TIMING ──
        lines.append("")
        lines.append("[SESSION & TIMING]")
        lines.append(f"  Session: {self.session_state}")
        lines.append(f"  Pause Window Active: {self.pause_window_active}")
        lines.append(f"  Economic Event Near: {self.economic_event_near}")

        # ── SUB-AGENTS ──
        lines.append("")
        lines.append("[SUB-AGENTS ANALYSIS]")
        lines.append(f"  Type: {self.analysis_type}  |  Consensus: {self.consensus_count}/3")
        lines.append(f"  Technical: {self.technical_bias}")
        lines.append(f"  Sentiment: {self.sentiment_bias}")
        lines.append(f"  News Impact: {self.news_impact}")
        lines.append(f"  Fundamental: {self.fundamental_bias}")
        lines.append(f"  Risk Assessment: {self.risk_assessment}")
        if self.formatted_summary:
            lines.append(f"  Summary: {self.formatted_summary}")

        # ── RAG CONTEXT ──
        lines.append("")
        lines.append("[RAG CONTEXT]")
        lines.append(f"  Similar Trades Found: {self.similar_trades_found}")
        lines.append(f"  Historical Win Rate: {self.historical_win_rate_similar:.1f}%")
        lines.append(f"  Avg PnL: {self.avg_pnl_similar_pct:+.2f}%  |  Avg Duration: {self.avg_duration_similar_min:.0f}min")
        if self.most_recent_similar_trade:
            lines.append(f"  Most Recent: {self.most_recent_similar_trade}")
        lines.append(f"  RAG Confidence Boost: {self.rag_confidence_boost:+.3f}")
        lines.append(f"  Autopsy Patterns Found: {self.autopsy_patterns_found}")
        if self.autopsy_warning:
            lines.append(f"  ⚠ AUTOPSY WARNING: {self.autopsy_warning}")
        if self.hardcoded_rules_applied > 0:
            lines.append(f"  Hardcoded Rules Applied: {self.hardcoded_rules_applied}")
            for rule in self.hardcoded_rules_list:
                lines.append(f"    - {rule}")

        # ── RISK OVERLAY ──
        lines.append("")
        lines.append("[RISK OVERLAY]")
        lines.append(f"  VaR 1%: {self.var_score_1pct:.3f}")
        lines.append(f"  Daily Drawdown: {self.current_daily_drawdown_pct:.2f}%  (limit hit: {self.max_drawdown_limit_hit})")
        lines.append(f"  Exposure: current {self.current_exposure_pct:.2f}%  |  corr-adj {self.correlation_adjusted_exposure_pct:.2f}%")
        lines.append(f"  Regime Max Leverage: {self.regime_adjusted_max_leverage}x")
        lines.append(f"  Session Confidence Modifier: {self.session_confidence_modifier:.2f}x")

        # ── TASK ──
        lines.append("")
        lines.append("═" * 75)
        lines.append("YOUR TASK: Analyze all data above and make a trading decision.")
        lines.append("Output JSON:")
        lines.append('  {"side": "BUY|SELL|NEUTRAL", "confidence": 0.0-1.0,')
        lines.append('   "entry_price": float, "stop_loss": float, "take_profit": float,')
        lines.append('   "position_size_pct": float, "leverage": int, "reasoning": "..."}')
        lines.append("═" * 75)

        return "\n".join(lines)

    # ═══════════════════════════════════════════════════════════════════════
    # HELPERS
    # ═══════════════════════════════════════════════════════════════════════

    def to_dict(self) -> Dict[str, Any]:
        """Return a plain dict of all fields (native Python types)."""
        return asdict(self)

    def __repr__(self) -> str:
        """Compact representation for debugging."""
        return (
            f"TimeSeal(signal_id={self.signal_id!r}, symbol={self.symbol!r}, "
            f"timeframe={self.timeframe!r}, regime={self.regime!r}, "
            f"side={self.side!r}, confidence={self.confidence:.2f})"
        )
