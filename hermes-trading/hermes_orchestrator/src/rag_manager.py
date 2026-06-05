"""
Hermes RAG Manager — Dual ChromaDB com temporal decay.

Coleções:
  - hermes_trade_memory:  trades passados com resultado
  - hermes_loss_autopsy:  padrões de perdas por flag

Temporal decay: relevance × exp(-days_old / 30)
  - Trades de 30 dias: 37% do peso original
  - Trades de 90 dias: 5% do peso original (cutoff)
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

CHROMA_HOST = os.getenv("CHROMA_HOST", "localhost")
CHROMA_PORT = int(os.getenv("CHROMA_PORT", "8200"))
MAX_AGE_DAYS = 90
TEMPORAL_HALF_LIFE = 30  # days


@dataclass
class RAGContext:
    """Contexto retornado pela query RAG."""
    count: int = 0
    win_rate: float = 0.0
    avg_pnl_pct: float = 0.0
    avg_duration_min: float = 0.0
    most_recent: str = ""
    confidence_boost: float = 0.0
    raw_docs: List[str] = None

    def __post_init__(self):
        if self.raw_docs is None:
            self.raw_docs = []


@dataclass
class AutopsyContext:
    """Contexto retornado pela query de autópsias."""
    count: int = 0
    warning: str = ""
    top_flags: List[str] = None
    patterns: List[Dict] = None

    def __post_init__(self):
        if self.top_flags is None:
            self.top_flags = []
        if self.patterns is None:
            self.patterns = []


@dataclass
class HardcodedRuleResult:
    """Resultado do check de regras hardcoded."""
    blocked: bool = False
    rule_name: str = ""
    rules_applied_count: int = 0
    rules_applied_names: List[str] = None

    def __post_init__(self):
        if self.rules_applied_names is None:
            self.rules_applied_names = []


class HermesRAGManager:
    """
    Gerenciador de RAG dual para Hermes.

    Usa ChromaDB para busca semântica com temporal decay.
    Fallback gracioso se ChromaDB indisponível.
    """

    def __init__(self):
        self._chroma = None
        self.trade_memory = None
        self.loss_autopsy = None

    async def initialize(self) -> None:
        """Conectar ao ChromaDB e garantir coleções."""
        try:
            import chromadb
            self._chroma = chromadb.HttpClient(
                host=CHROMA_HOST,
                port=CHROMA_PORT,
            )
            self.trade_memory = self._chroma.get_or_create_collection(
                "hermes_trade_memory"
            )
            self.loss_autopsy = self._chroma.get_or_create_collection(
                "hermes_loss_autopsy"
            )
            logger.info(
                f"ChromaDB connected — "
                f"trade_memory: {self.trade_memory.count()} docs | "
                f"loss_autopsy: {self.loss_autopsy.count()} docs"
            )
        except Exception as e:
            logger.warning(f"ChromaDB unavailable: {e} — RAG disabled")
            self._chroma = None

    async def query_similar_trades(
        self,
        symbol: str,
        timeframe: str,
        regime: str,
        max_age_days: int = MAX_AGE_DAYS,
    ) -> RAGContext:
        """
        Buscar trades similares com temporal decay.

        Query: [REGIME] SYMBOL TIMEFRAME
        Filtra: mesmo symbol + mesmo regime
        Ordena: sim_score × exp(-days_old / 30)
        """
        if not self.trade_memory:
            return RAGContext()

        try:
            # Filtro por symbol E regime
            where = {
                "$and": [
                    {"symbol": {"$eq": symbol}},
                    {"regime": {"$eq": regime}},
                ]
            }

            results = self.trade_memory.query(
                query_texts=[f"[{regime.upper()}] {symbol} {timeframe}"],
                n_results=10,
                where=where,
            )

            if not results["documents"] or not results["documents"][0]:
                return RAGContext()

            # Aplicar temporal decay
            scored: List[Tuple[float, str, Dict]] = []
            now = datetime.now()

            for i, doc in enumerate(results["documents"][0]):
                meta = results["metadatas"][0][i]
                sim = 1.0 - results["distances"][0][i]

                # Calcular idade
                ts = meta.get("timestamp", datetime.now().isoformat())
                try:
                    trade_dt = datetime.fromisoformat(ts)
                    days_old = (now - trade_dt).days
                except Exception:
                    days_old = 0

                # Filtrar muito antigos
                if days_old > max_age_days:
                    continue

                # Temporal decay: exp(-days / 30)
                temporal_weight = math.exp(-days_old / TEMPORAL_HALF_LIFE)
                final_score = sim * temporal_weight

                scored.append((final_score, doc, meta))

            # Top 5 por score
            top5 = sorted(scored, key=lambda x: -x[0])[:5]
            return self._build_rag_context(top5)

        except Exception as e:
            logger.warning(f"RAG query_similar_trades error: {e}")
            return RAGContext()

    async def query_loss_patterns(
        self,
        symbol: str,
        regime: str,
        vpin: float,
        drift_score: float,
    ) -> AutopsyContext:
        """
        Buscar padrões de perda similares.

        Ajuda Hermes a evitar erros recorrentes.
        """
        if not self.loss_autopsy:
            return AutopsyContext()

        try:
            # Query contextual
            query_text = f"[{regime.upper()}] LOSS {symbol}"
            where = {"symbol": {"$eq": symbol}}

            results = self.loss_autopsy.query(
                query_texts=[query_text],
                n_results=5,
                where=where,
            )

            if not results["documents"] or not results["documents"][0]:
                return AutopsyContext()

            # Extrair flags mais comuns
            all_flags = []
            for meta in results["metadatas"][0]:
                flags = meta.get("warning_flags", [])
                if isinstance(flags, str):
                    try:
                        flags = json.loads(flags)
                    except Exception:
                        flags = []
                all_flags.extend(flags)

            # Contar flags
            flag_counts: Dict[str, int] = {}
            for flag in all_flags:
                flag_counts[flag] = flag_counts.get(flag, 0) + 1

            top_flags = sorted(flag_counts, key=lambda f: -flag_counts[f])[:3]

            # Gerar warning
            warning = ""
            if top_flags:
                # Flags específicas que aumentam risco
                danger_flags = {"high_vpin_at_entry", "high_conflict_score", "deribit_institutional_hedge"}
                active_danger = [f for f in top_flags if f in danger_flags]
                if active_danger:
                    warning = f"Padrões de perda detectados: {', '.join(active_danger)}"

                # Verificar se condições atuais se enquadram
                if "high_vpin_at_entry" in top_flags and vpin > 0.60:
                    warning += f" | VPIN atual {vpin:.2f} é similar a perdas passadas"
                if "high_drift_at_entry" in top_flags and drift_score > 0.50:
                    warning += f" | Drift {drift_score:.2f} é similar a perdas passadas"

            return AutopsyContext(
                count=len(results["documents"][0]),
                warning=warning.strip(" |"),
                top_flags=top_flags,
            )

        except Exception as e:
            logger.warning(f"RAG query_loss_patterns error: {e}")
            return AutopsyContext()

    async def save_trade(self, document: str, result) -> None:
        """
        Salvar trade no ChromaDB.

        Document format: "[REGIME] Trade BUY BTCUSDT M30 WIN pnl=1.34%"
        """
        if not self.trade_memory:
            return

        try:
            self.trade_memory.add(
                documents=[document],
                metadatas=[{
                    "symbol": result.symbol,
                    "regime": result.regime,
                    "side": result.side,
                    "pnl_pct": float(result.pnl_pct),
                    "close_reason": result.close_reason,
                    "timestamp": datetime.now().isoformat(),
                }],
                ids=[str(result.trade_id)],
            )
            logger.info(f"Trade saved to RAG: {document[:60]}...")
        except Exception as e:
            logger.warning(f"Failed to save trade to RAG: {e}")

    async def save_loss_autopsy(self, symbol: str, regime: str, flags: List[str]) -> None:
        """Salvar autopsia de perda no ChromaDB."""
        if not self.loss_autopsy:
            return

        try:
            doc = f"[{regime.upper()}] LOSS {symbol} flags={','.join(flags)}"
            self.loss_autopsy.add(
                documents=[doc],
                metadatas=[{
                    "symbol": symbol,
                    "regime": regime,
                    "warning_flags": json.dumps(flags),
                    "timestamp": datetime.now().isoformat(),
                }],
                ids=[f"{symbol}_{int(time.time())}"],
            )
        except Exception as e:
            logger.warning(f"Failed to save loss autopsy: {e}")

    def _build_rag_context(self, top5: List[Tuple[float, str, Dict]]) -> RAGContext:
        """Construir RAGContext a partir dos top-5 resultados."""
        if not top5:
            return RAGContext()

        # Extrair métricas
        pnls = []
        durations = []
        wins = 0

        for score, doc, meta in top5:
            pnl = meta.get("pnl_pct", 0.0)
            pnls.append(float(pnl))
            if float(pnl) > 0:
                wins += 1
            duration = meta.get("duration_min", 0.0)
            if duration:
                durations.append(float(duration))

        count = len(top5)
        win_rate = (wins / count * 100) if count > 0 else 0.0
        avg_pnl = sum(pnls) / len(pnls) if pnls else 0.0
        avg_dur = sum(durations) / len(durations) if durations else 0.0

        # Confidence boost baseado no win rate
        confidence_boost = 0.0
        if win_rate > 65:
            confidence_boost = 0.05
        elif win_rate > 75:
            confidence_boost = 0.10
        elif win_rate < 40:
            confidence_boost = -0.05

        # Most recent document
        most_recent = top5[0][1] if top5 else ""

        return RAGContext(
            count=count,
            win_rate=round(win_rate, 1),
            avg_pnl_pct=round(avg_pnl, 3),
            avg_duration_min=round(avg_dur, 1),
            most_recent=most_recent[:120],
            confidence_boost=round(confidence_boost, 3),
            raw_docs=[doc for _, doc, _ in top5],
        )
