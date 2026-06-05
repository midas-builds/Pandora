"""
Hermes Orchestrator — Nous Research Hermes Agent.

Fluxo principal por ciclo:
  1. Ler TimeSeal do Redis (hermes:ml_signals:{symbol})
  2. pre_llm_veto_check — bloquear sem chamar LLM se óbvio
  3. Sub-agentes paralelos (asyncio.gather) — technical, sentiment, macro
  4. Dual RAG — query_similar_trades + query_loss_patterns (paralelo)
  5. HardcodedRulesEngine.check()
  6. Hermes LLM decide (claude-opus-4 para M30+, claude-haiku-4-5 para M15)
  7. Publicar hermes:signals se confidence >= MIN_CONFIDENCE
  8. Salvar sinal no DB
  9. Publicar heartbeat + shared memory

Decisões de arquitetura:
  - Sub-Agente Técnico NÃO recebe ml_briefing (independência garantida)
  - HardcodedRules SEMPRE rodam ANTES do LLM
  - Heartbeat publicado em TODA iteração (mesmo em veto/reject)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import redis.asyncio as aioredis

from ml_engine.cex_intelligence.models.timeseal import TimeSeal
from .sub_agents import SubAgents
from .rag_manager import HermesRAGManager
from .hardcoded_rules_engine import HardcodedRulesEngine
from .shared_memory_writer import SharedMemoryWriter

logger = logging.getLogger(__name__)

# Configuração
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
MIN_CONFIDENCE = float(os.getenv("MIN_CONFIDENCE", "0.60"))

# Seleção de modelo por timeframe
MODEL_BY_TIMEFRAME: Dict[str, str] = {
    "15m": "claude-haiku-4-5",   # Rápido para M15
    "30m": "claude-opus-4-5",  # Mais capaz para M30+
    "1h":  "claude-opus-4-5",
    "4h":  "claude-opus-4-5",
}

# Timeframes que rodam full analysis (todos os 3 sub-agentes)
FULL_ANALYSIS_TIMEFRAMES = {"30m", "1h", "4h", "1d"}


@dataclass
class VetoResult:
    """Resultado do pre_llm_veto_check."""
    blocked: bool
    reason: str = ""
    layer: str = ""


@dataclass
class HermesDecision:
    """Decisão final do Hermes LLM."""
    side: str = "NEUTRAL"
    confidence: float = 0.0
    entry_price: float = 0.0
    stop_loss: float = 0.0
    take_profit: float = 0.0
    rr_ratio: float = 0.0
    position_size_pct: float = 0.0
    leverage: int = 1
    reasoning: str = ""
    veto_checks_passed: list = None
    order_type: str = "POST_ONLY"
    urgency_level: str = "medium"

    def __post_init__(self):
        if self.veto_checks_passed is None:
            self.veto_checks_passed = []


class HermesOrchestrator:
    """
    Orquestrador principal Hermes — decisão de trading via LLM.

    Uma instância por processo. Loop contínuo de análise de sinais.
    """

    def __init__(self):
        self.redis: Optional[aioredis.Redis] = None
        self.sub_agents = SubAgents()
        self.rag_manager = HermesRAGManager()
        self.hardcoded_rules = HardcodedRulesEngine()
        self.shared_memory_writer = SharedMemoryWriter()
        self._heartbeat_version: int = 0
        # Initialize Anthropic client once (reuses HTTP connection pool)
        try:
            import anthropic
            self._anthropic_client = anthropic.Anthropic()
        except Exception:
            self._anthropic_client = None

    async def start(self) -> None:
        """Inicializar conexões e iniciar loop."""
        self.redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
        await self.rag_manager.initialize()
        logger.info("HermesOrchestrator started. Redis + RAG ready.")

    async def stop(self) -> None:
        """Fechar conexões graciosamente."""
        if self.redis:
            await self.redis.close()
        logger.info("HermesOrchestrator stopped.")

    async def run_analysis_cycle(self, symbol: str, timeframe: str) -> None:
        """
        Ciclo completo de análise para um símbolo/timeframe.

        Este método é chamado a cada nova vela fechada.
        """
        cycle_start = time.time()
        logger.info(f"Analysis cycle: {symbol} {timeframe}")

        # ── 1. Ler TimeSeal do Redis ──────────────────────────────────────────
        try:
            ts_raw = await self.redis.hgetall(f"hermes:ml_signals:{symbol}")
            if not ts_raw:
                logger.warning(f"No TimeSeal for {symbol} in Redis")
                await self._publish_heartbeat()
                return
            timeseal = TimeSeal.from_redis_dict(ts_raw)
        except Exception as e:
            logger.error(f"Failed to load TimeSeal for {symbol}: {e}")
            await self._publish_heartbeat()
            return

        # ── 2. Pre-LLM Veto Check ─────────────────────────────────────────────
        veto = await self.pre_llm_veto_check(timeseal)
        if veto.blocked:
            logger.info(f"Signal vetoed at {veto.layer}: {veto.reason}")
            await self._save_rejected_signal(symbol, timeframe, timeseal, veto)
            await self._publish_heartbeat()
            return

        # ── 3. Sub-Agentes (paralelo) ─────────────────────────────────────────
        if self._should_run_full_analysis(timeframe):
            # M30+ → 3 sub-agentes em paralelo
            results = await asyncio.gather(
                self.sub_agents.technical_analysis(timeseal.to_technical_agent_context()),
                self.sub_agents.sentiment_analysis(timeseal.to_sentiment_agent_context()),
                self.sub_agents.macro_analysis(timeseal.to_macro_agent_context()),
                return_exceptions=True,
            )
            agents_result = self.sub_agents.merge_results(results)
        else:
            # M15 → só técnico (velocidade)
            tech = await self.sub_agents.technical_analysis(timeseal.to_technical_agent_context())
            agents_result = self.sub_agents.technical_only(tech)

        # Merge no TimeSeal
        timeseal = self._apply_agents_analysis(timeseal, agents_result)

        # ── 4. Dual RAG (paralelo) ────────────────────────────────────────────
        rag_memory, rag_autopsy = await asyncio.gather(
            self.rag_manager.query_similar_trades(symbol, timeframe, timeseal.regime),
            self.rag_manager.query_loss_patterns(
                symbol,
                timeseal.regime,
                timeseal.order_flow_toxicity_vpin,
                timeseal.drift_score,
            ),
        )

        # ── 5. HardcodedRulesEngine ───────────────────────────────────────────
        hr = await self.hardcoded_rules.check(timeseal)
        if hr.blocked:
            logger.info(f"Hardcoded rule blocked: {hr.rule_name}")
            await self._save_rejected_signal(
                symbol, timeframe, timeseal,
                VetoResult(blocked=True, reason=hr.rule_name, layer="hardcoded_rules"),
            )
            await self._publish_heartbeat()
            return

        # Aplicar contexto RAG + regras no TimeSeal
        timeseal = self._apply_rag_context(timeseal, rag_memory, rag_autopsy, hr)

        # ── 6. LLM Decision ───────────────────────────────────────────────────
        model = self._select_model(timeframe)
        decision = await self._llm_decide(timeseal, model)
        timeseal = self._apply_decision(timeseal, decision)

        # ── 7. Publicar sinal se aprovado ─────────────────────────────────────
        if decision.side != "NEUTRAL" and decision.confidence >= MIN_CONFIDENCE:
            await self.redis.xadd(
                "hermes:signals",
                timeseal.to_redis_dict(),
                maxlen=100,
            )
            logger.info(
                f"Signal published: {symbol} {decision.side} "
                f"conf={decision.confidence:.2f} entry={decision.entry_price:.2f}"
            )

        # ── 8. Salvar no DB ───────────────────────────────────────────────────
        await self._save_signal_to_db(timeseal, executed=(decision.side != "NEUTRAL"))

        # ── 9. Heartbeat + Shared Memory ──────────────────────────────────────
        await self._publish_heartbeat()
        self.shared_memory_writer.write_state(timeseal, version=self._heartbeat_version)

        elapsed_ms = int((time.time() - cycle_start) * 1000)
        logger.info(f"Cycle complete: {symbol} {timeframe} in {elapsed_ms}ms")

    async def pre_llm_veto_check(self, timeseal: TimeSeal) -> VetoResult:
        """
        Verificações rápidas antes de chamar o LLM.

        Bloqueia se condições óbviamente adversas — economiza tokens.
        Execução < 1ms (sem I/O).
        """
        # Veto 1: Oracle inseguro
        if not timeseal.price_oracle_safe:
            return VetoResult(blocked=True, reason="oracle_unsafe", layer="oracle_check")

        # Veto 2: Pause window ativa
        if timeseal.pause_window_active:
            return VetoResult(blocked=True, reason="pause_window_active", layer="session_check")

        # Veto 3: Circuit breaker aberto
        if timeseal.circuit_breaker_open:
            return VetoResult(blocked=True, reason="circuit_breaker_open", layer="ml_check")

        # Veto 4: Regime proíbe trading
        if timeseal.regime in ("volatile", "systemic_risk"):
            return VetoResult(blocked=True, reason=f"regime_{timeseal.regime}", layer="regime_check")

        # Veto 5: Deribit veto ativo
        if timeseal.deribit_veto_active:
            return VetoResult(blocked=True, reason="deribit_veto_active", layer="deribit_check")

        # Veto 6: Daily drawdown excedido
        if timeseal.max_drawdown_limit_hit:
            return VetoResult(blocked=True, reason="max_drawdown_limit_hit", layer="risk_check")

        # Veto 7: Confidence abaixo do mínimo aceitável
        if timeseal.direction_prob_up < 0.30 and timeseal.direction_prob_down < 0.30:
            return VetoResult(blocked=True, reason="direction_prob_too_low", layer="ml_check")

        return VetoResult(blocked=False)

    def _should_run_full_analysis(self, timeframe: str) -> bool:
        """M30+ roda os 3 sub-agentes. M15 roda só técnico."""
        return timeframe in FULL_ANALYSIS_TIMEFRAMES

    def _select_model(self, timeframe: str) -> str:
        """Selecionar modelo LLM baseado no timeframe."""
        return MODEL_BY_TIMEFRAME.get(timeframe, "claude-haiku-4-5")

    def _apply_agents_analysis(self, timeseal: TimeSeal, agents_result: Dict) -> TimeSeal:
        """Aplicar resultado dos sub-agentes no TimeSeal."""
        timeseal.technical_bias = agents_result.get("technical_bias", "neutral")
        timeseal.sentiment_bias = agents_result.get("sentiment_bias", "neutral")
        timeseal.fundamental_bias = agents_result.get("fundamental_bias", "neutral")
        timeseal.risk_assessment = agents_result.get("risk_assessment", "moderate")
        timeseal.consensus_count = agents_result.get("consensus_count", 0)
        timeseal.formatted_summary = agents_result.get("formatted_summary", "")
        timeseal.analysis_type = agents_result.get("analysis_type", "full")
        return timeseal

    def _apply_rag_context(self, timeseal: TimeSeal, rag_memory, rag_autopsy, hr) -> TimeSeal:
        """Aplicar contexto RAG e regras no TimeSeal."""
        if rag_memory:
            timeseal.similar_trades_found = rag_memory.get("count", 0)
            timeseal.historical_win_rate_similar = rag_memory.get("win_rate", 0.0)
            timeseal.avg_pnl_similar_pct = rag_memory.get("avg_pnl_pct", 0.0)
            timeseal.avg_duration_similar_min = rag_memory.get("avg_duration_min", 0.0)
            timeseal.most_recent_similar_trade = rag_memory.get("most_recent", "")
            timeseal.rag_confidence_boost = rag_memory.get("confidence_boost", 0.0)

        if rag_autopsy:
            timeseal.autopsy_patterns_found = rag_autopsy.get("count", 0)
            timeseal.autopsy_warning = rag_autopsy.get("warning", "")

        if hr:
            timeseal.hardcoded_rules_applied = hr.rules_applied_count
            timeseal.hardcoded_rules_list = hr.rules_applied_names

        return timeseal

    def _apply_decision(self, timeseal: TimeSeal, decision: HermesDecision) -> TimeSeal:
        """Aplicar decisão do Hermes no TimeSeal."""
        timeseal.side = decision.side
        timeseal.confidence = decision.confidence
        timeseal.entry_price = decision.entry_price
        timeseal.stop_loss = decision.stop_loss
        timeseal.take_profit = decision.take_profit
        timeseal.rr_ratio = decision.rr_ratio
        timeseal.position_size_pct = decision.position_size_pct
        timeseal.leverage = decision.leverage
        timeseal.reasoning = decision.reasoning
        timeseal.veto_checks_passed = decision.veto_checks_passed
        timeseal.order_type = decision.order_type
        timeseal.urgency_level = decision.urgency_level
        return timeseal

    async def _llm_decide(self, timeseal: TimeSeal, model: str) -> HermesDecision:
        """
        Chamar Hermes LLM para decisão final.

        Usa o prompt completo do TimeSeal como input.
        Retorna HermesDecision parseado do JSON do LLM.
        """
        prompt = timeseal.to_hermes_full_prompt()

        # Selecionar system prompt baseado no timeframe
        system_prompt = self._load_system_prompt(timeseal.timeframe)

        try:
            client = self._anthropic_client
            if client is None:
                import anthropic
                client = anthropic.Anthropic()

            response = client.messages.create(
                model=model,
                max_tokens=1024,
                system=system_prompt,
                messages=[{"role": "user", "content": prompt}],
            )

            # Parsear resposta JSON
            content = response.content[0].text
            return self._parse_decision(content, timeseal)

        except Exception as e:
            logger.error(f"LLM decision failed: {e}")
            # Fallback seguro
            return HermesDecision(side="NEUTRAL", confidence=0.0, reasoning=f"LLM error: {e}")

    def _parse_decision(self, content: str, timeseal: TimeSeal) -> HermesDecision:
        """Parsear JSON do LLM em HermesDecision."""
        try:
            # Extrair JSON do conteúdo
            import re
            json_match = re.search(r'\{[^{}]*\}', content, re.DOTALL)
            if not json_match:
                raise ValueError("No JSON found in LLM response")

            data = json.loads(json_match.group())

            # Calcular RR ratio se não fornecido
            entry = float(data.get("entry_price", timeseal.bybit_price))
            sl = float(data.get("stop_loss", 0))
            tp = float(data.get("take_profit", 0))
            rr = 0.0
            if entry and sl and tp:
                risk = abs(entry - sl)
                reward = abs(tp - entry)
                rr = round(reward / risk, 2) if risk > 0 else 0.0

            return HermesDecision(
                side=data.get("side", "NEUTRAL").upper(),
                confidence=float(data.get("confidence", 0.0)),
                entry_price=entry,
                stop_loss=sl,
                take_profit=tp,
                rr_ratio=rr,
                position_size_pct=float(data.get("position_size_pct", 1.0)),
                leverage=int(data.get("leverage", 1)),
                reasoning=data.get("reasoning", ""),
                veto_checks_passed=["oracle_check", "session_check", "regime_check",
                                    "deribit_check", "risk_check"],
                order_type=data.get("order_type", "POST_ONLY"),
                urgency_level=data.get("urgency_level", "medium"),
            )
        except Exception as e:
            logger.error(f"Failed to parse LLM decision: {e}\nContent: {content[:200]}")
            return HermesDecision(side="NEUTRAL", confidence=0.0, reasoning=f"Parse error: {e}")

    def _load_system_prompt(self, timeframe: str) -> str:
        """Carregar system prompt do arquivo."""
        prompt_file = "system_m15.txt" if timeframe == "15m" else "system_m30plus.txt"
        prompt_path = os.path.join(
            os.path.dirname(__file__),
            "..", "prompts", prompt_file
        )
        try:
            with open(prompt_path, "r") as f:
                return f.read()
        except Exception:
            return "You are Hermes, an expert crypto trading AI. Analyze the data and make a trading decision. Output JSON."

    async def _save_rejected_signal(
        self,
        symbol: str,
        timeframe: str,
        timeseal: TimeSeal,
        veto: VetoResult,
    ) -> None:
        """Salvar sinal rejeitado no Redis para análise."""
        try:
            await self.redis.xadd(
                "hermes:rejected_signals",
                {
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "reason": veto.reason,
                    "layer": veto.layer,
                    "regime": timeseal.regime,
                    "ts": str(int(time.time() * 1000)),
                },
                maxlen=500,
            )
        except Exception as e:
            logger.warning(f"Failed to save rejected signal: {e}")

    async def _save_signal_to_db(self, timeseal: TimeSeal, executed: bool) -> None:
        """Salvar sinal no TimescaleDB via Redis stream."""
        try:
            data = timeseal.to_redis_dict()
            data["executed"] = "1" if executed else "0"
            await self.redis.xadd("hermes:signals_db", data, maxlen=1000)
        except Exception as e:
            logger.warning(f"Failed to save signal to DB stream: {e}")

    async def _publish_heartbeat(self) -> None:
        """Publicar heartbeat a cada ciclo (TTL 30s)."""
        self._heartbeat_version += 1
        try:
            # Store as a Hash so the Rust executor can read with HGET
            ts_ms = str(int(time.time() * 1000))
            await self.redis.hset(
                "hermes:heartbeat",
                mapping={
                    "ts_ms": ts_ms,
                    "cycle_count": str(self._heartbeat_version),
                    "status": "ok",
                },
            )
            await self.redis.expire("hermes:heartbeat", 30)
        except Exception as e:
            logger.warning(f"Failed to publish heartbeat: {e}")
