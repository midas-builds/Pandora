"""
Loss Autopsy Engine — 7 programmatic flags. SEM LLM. Execução <100ms.

Triggered after any losing trade to diagnose root cause.
Results saved to DB and injected into next cycle via RAG.

Flags:
  P1: polymarket_diverged
  P2: circuit_breaker_warning
  P3: funding_against_position
  P4: high_drift_at_entry
  P5: high_vpin_at_entry
  P6: deribit_institutional_hedge
  P7: high_conflict_score
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import List, Optional
from uuid import UUID

logger = logging.getLogger(__name__)


@dataclass
class LossAutopsy:
    """Resultado da autopsia de uma perda."""
    trade_id: UUID
    symbol: str
    timeframe: str
    ml_regime: str
    warning_flags: List[str] = field(default_factory=list)
    vpin_at_entry: float = 0.0
    drift_score_at_entry: float = 0.0
    deribit_pc_ratio: float = 1.0
    btc_eth_corr_at_entry: float = 0.0
    conflict_score: float = 0.0
    movement_energy_at_entry: float = 0.0
    poc_entry_quality: str = "unknown"
    primary_cause: str = ""


class LossAutopsyEngine:
    """
    7 verificacoes programaticas. SEM LLM. Execucao <100ms.

    Cada flag representa um padrao de erro identificavel
    no momento da entrada do trade perdedor.
    """

    async def perform_autopsy(self, signal, result) -> LossAutopsy:
        """
        Executar as 7 verificacoes de autopsia.

        Args:
            signal: TimeSeal do momento da entrada
            result: Resultado do trade (com trade_id, pnl)

        Returns:
            LossAutopsy com todas as flags detectadas
        """
        flags = []

        # P1: Polymarket divergia do preco?
        if ((signal.side == "BUY" and signal.polymarket_bear_prob > 0.60) or
            (signal.side == "SELL" and signal.polymarket_bull_prob > 0.60)):
            flags.append("polymarket_diverged")

        # P2: CircuitBreaker estava proximo de abrir?
        if signal.circuit_breaker_failure_count >= 2:
            flags.append("circuit_breaker_warning")

        # P3: Funding extremo no mesmo sentido da posicao?
        if ((signal.side == "BUY" and signal.funding_rate > 0.005) or
            (signal.side == "SELL" and signal.funding_rate < -0.005)):
            flags.append("funding_against_position")

        # P4: Drift score alto na entrada?
        if signal.drift_score > 0.50:
            flags.append("high_drift_at_entry")

        # P5: VPIN alto (toxicidade de fluxo)?
        if signal.order_flow_toxicity_vpin > 0.60:
            flags.append("high_vpin_at_entry")

        # P6: Deribit P/C ratio indicava hedge institucional?
        if signal.side == "BUY" and signal.deribit_put_call_ratio > 2.0:
            flags.append("deribit_institutional_hedge")

        # P7: Conflict Score alto (ML vs Flow divergiam)?
        if signal.conflict_score > 0.30:
            flags.append("high_conflict_score")

        primary = flags[0] if flags else ""

        if flags:
            logger.warning(
                f"Autopsy flags for trade {result.trade_id}: "
                f"{' '.join(flags)} | "
                f"regime={signal.regime} | "
                f"vpin={signal.order_flow_toxicity_vpin:.2f} | "
                f"conflict={signal.conflict_score:.2f}"
            )

        return LossAutopsy(
            trade_id=result.trade_id,
            symbol=signal.symbol,
            timeframe=signal.timeframe,
            ml_regime=signal.regime,
            warning_flags=flags,
            vpin_at_entry=signal.order_flow_toxicity_vpin,
            drift_score_at_entry=signal.drift_score,
            deribit_pc_ratio=signal.deribit_put_call_ratio,
            btc_eth_corr_at_entry=signal.btc_eth_corr_4h,
            conflict_score=signal.conflict_score,
            movement_energy_at_entry=signal.movement_energy,
            poc_entry_quality=signal.poc_entry_quality,
            primary_cause=primary,
        )

    async def save_autopsy(self, db, autopsy: LossAutopsy) -> None:
        """Salvar autopsia no banco."""
        try:
            await db.execute(
                """
                INSERT INTO loss_autopsy
                    (trade_id, symbol, timeframe, ml_regime, warning_flags,
                     vpin_at_entry, drift_score_at_entry, deribit_pc_ratio,
                     btc_eth_corr_at_entry, conflict_score, movement_energy_at_entry,
                     poc_entry_quality)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                """,
                autopsy.trade_id,
                autopsy.symbol,
                autopsy.timeframe,
                autopsy.ml_regime,
                autopsy.warning_flags,
                autopsy.vpin_at_entry,
                autopsy.drift_score_at_entry,
                autopsy.deribit_pc_ratio,
                autopsy.btc_eth_corr_at_entry,
                autopsy.conflict_score,
                autopsy.movement_energy_at_entry,
                autopsy.poc_entry_quality,
            )
        except Exception as e:
            logger.error(f"Failed to save autopsy: {e}")
