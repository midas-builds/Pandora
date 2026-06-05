"""
Sub-Agents — 3 agentes especialistas paralelos.

Cada sub-agente:
  1. Recebe contexto específico do TimeSeal
  2. Chama Claude Haiku (timeout 3s)
  3. Retorna análise estruturada

Agentes:
  - TechnicalAgent:  price action, microstructure, volume profile, VPIN
  - SentimentAgent:  news, polymarket, deribit, whale, fear/greed
  - MacroAgent:      VIX, DXY, SPY, NUPL, ETF flows, session, calendar

REGRA CRÍTICA: TechnicalAgent NÃO recebe ml_briefing — independência garantida.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

HAIKU_MODEL = "claude-haiku-4-5"
SUB_AGENT_TIMEOUT = 3.0  # seconds

# Carregar prompts
_PROMPT_DIR = os.path.join(os.path.dirname(__file__), "..", "prompts")


def _load_prompt(filename: str) -> str:
    """Carregar prompt do arquivo."""
    try:
        with open(os.path.join(_PROMPT_DIR, filename), "r") as f:
            return f.read()
    except Exception:
        return ""


@dataclass
class TechnicalResult:
    bias: str = "neutral"   # "bullish", "bearish", "neutral"
    confidence: float = 0.5
    key_levels: List[float] = None
    notes: str = ""
    error: bool = False

    def __post_init__(self):
        if self.key_levels is None:
            self.key_levels = []


@dataclass
class SentimentResult:
    bias: str = "neutral"
    confidence: float = 0.5
    catalyst: bool = False
    notes: str = ""
    error: bool = False


@dataclass
class MacroResult:
    bias: str = "neutral"
    confidence: float = 0.5
    risk_level: str = "moderate"
    notes: str = ""
    error: bool = False


@dataclass
class AgentsAnalysis:
    """Resultado consolidado dos 3 sub-agentes."""
    analysis_type: str = "full"
    technical_bias: str = "neutral"
    sentiment_bias: str = "neutral"
    fundamental_bias: str = "neutral"
    news_impact: str = "low"
    risk_assessment: str = "moderate"
    consensus_count: int = 0
    formatted_summary: str = ""


class SubAgents:
    """
    Gerenciador dos 3 sub-agentes paralelos.

    Usa Claude Haiku para velocidade (timeout 3s por agente).
    Falhas são tratadas com resultado neutro — nunca bloqueiam o ciclo.
    """

    def __init__(self):
        self._client = None

    def _get_client(self):
        """Obter cliente Anthropic (lazy init)."""
        if self._client is None:
            try:
                import anthropic
                self._client = anthropic.AsyncAnthropic()
            except Exception as e:
                logger.error(f"Failed to init Anthropic client: {e}")
        return self._client

    async def _call_haiku(self, system: str, user: str) -> str:
        """Chamar Claude Haiku com timeout 3s."""
        client = self._get_client()
        if not client:
            return ""

        response = await client.messages.create(
            model=HAIKU_MODEL,
            max_tokens=512,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        return response.content[0].text

    def _parse_bias(self, text: str) -> tuple:
        """Extrair bias e confidence do texto do sub-agente."""
        text_lower = text.lower()

        # Tentar extrair JSON
        try:
            json_match = re.search(r'\{[^{}]*\}', text, re.DOTALL)
            if json_match:
                data = json.loads(json_match.group())
                bias = data.get("bias", "neutral")
                confidence = float(data.get("confidence", 0.5))
                notes = data.get("notes", text[:200])
                return bias, confidence, notes
        except Exception:
            pass

        # Fallback: análise de texto
        if any(w in text_lower for w in ["bullish", "buy", "long", "positive"]):
            bias = "bullish"
        elif any(w in text_lower for w in ["bearish", "sell", "short", "negative"]):
            bias = "bearish"
        else:
            bias = "neutral"

        return bias, 0.5, text[:200]

    async def technical_analysis(self, context: Dict[str, Any]) -> TechnicalResult:
        """
        Sub-Agente Técnico.

        CRÍTICO: Recebe timeseal.to_technical_agent_context() — SEM ml_briefing.
        Modelo: claude-haiku-4-5, timeout 3s.
        """
        system = _load_prompt("system_subagent_technical.txt") or (
            "You are a technical analyst for crypto markets. "
            "Analyze the data and output JSON: "
            "{\"bias\": \"bullish|bearish|neutral\", "
            "\"confidence\": 0.0-1.0, \"notes\": \"brief explanation\"}"
        )

        user = (
            f"Technical Analysis for {context.get('symbol', 'UNKNOWN')} "
            f"{context.get('timeframe', '30m')}:\n"
            f"{json.dumps(context, indent=2)}"
        )

        try:
            raw = await asyncio.wait_for(
                self._call_haiku(system, user),
                timeout=SUB_AGENT_TIMEOUT,
            )
            bias, conf, notes = self._parse_bias(raw)
            return TechnicalResult(bias=bias, confidence=conf, notes=notes)
        except asyncio.TimeoutError:
            logger.warning("TechnicalAgent timeout")
            return TechnicalResult(error=True)
        except Exception as e:
            logger.warning(f"TechnicalAgent error: {e}")
            return TechnicalResult(error=True)

    async def sentiment_analysis(self, context: Dict[str, Any]) -> SentimentResult:
        """
        Sub-Agente de Sentimento.

        Recebe: news_scores, deribit, polymarket, whale.
        Modelo: claude-haiku-4-5, timeout 3s.
        """
        system = _load_prompt("system_subagent_sentiment.txt") or (
            "You are a sentiment analyst for crypto markets. "
            "Analyze news, options data, and whale activity. "
            "Output JSON: {\"bias\": \"bullish|bearish|neutral\", "
            "\"confidence\": 0.0-1.0, \"catalyst\": true/false, \"notes\": \"brief\"}"
        )

        user = (
            f"Sentiment Analysis for {context.get('symbol', 'UNKNOWN')}:\n"
            f"{json.dumps(context, indent=2)}"
        )

        try:
            raw = await asyncio.wait_for(
                self._call_haiku(system, user),
                timeout=SUB_AGENT_TIMEOUT,
            )
            bias, conf, notes = self._parse_bias(raw)

            # Extrair catalyst
            catalyst = False
            try:
                json_match = re.search(r'\{[^{}]*\}', raw, re.DOTALL)
                if json_match:
                    data = json.loads(json_match.group())
                    catalyst = bool(data.get("catalyst", False))
            except Exception:
                pass

            return SentimentResult(bias=bias, confidence=conf, catalyst=catalyst, notes=notes)
        except asyncio.TimeoutError:
            logger.warning("SentimentAgent timeout")
            return SentimentResult(error=True)
        except Exception as e:
            logger.warning(f"SentimentAgent error: {e}")
            return SentimentResult(error=True)

    async def macro_analysis(self, context: Dict[str, Any]) -> MacroResult:
        """
        Sub-Agente Macro.

        Recebe: VIX, DXY, SPY, NUPL, ETF flows, session, calendar.
        Modelo: claude-haiku-4-5, timeout 3s.
        """
        system = _load_prompt("system_subagent_macro.txt") or (
            "You are a macro economist analyzing crypto markets. "
            "Focus on traditional markets correlation and global risk. "
            "Output JSON: {\"bias\": \"bullish|bearish|neutral\", "
            "\"confidence\": 0.0-1.0, \"risk_level\": \"low|moderate|high\", \"notes\": \"brief\"}"
        )

        user = (
            f"Macro Analysis for {context.get('symbol', 'UNKNOWN')}:\n"
            f"{json.dumps(context, indent=2)}"
        )

        try:
            raw = await asyncio.wait_for(
                self._call_haiku(system, user),
                timeout=SUB_AGENT_TIMEOUT,
            )
            bias, conf, notes = self._parse_bias(raw)

            # Extrair risk_level
            risk_level = "moderate"
            try:
                json_match = re.search(r'\{[^{}]*\}', raw, re.DOTALL)
                if json_match:
                    data = json.loads(json_match.group())
                    risk_level = data.get("risk_level", "moderate")
            except Exception:
                pass

            return MacroResult(bias=bias, confidence=conf, risk_level=risk_level, notes=notes)
        except asyncio.TimeoutError:
            logger.warning("MacroAgent timeout")
            return MacroResult(error=True)
        except Exception as e:
            logger.warning(f"MacroAgent error: {e}")
            return MacroResult(error=True)

    def merge_results(self, results: list) -> AgentsAnalysis:
        """
        Consolidar resultados dos 3 sub-agentes.

        Trata exceções com resultado neutro.
        consensus_count = quantos sub-agentes concordam com a direção dominante.
        """
        # Desempacotar resultados (podem ser exceções)
        technical = results[0] if not isinstance(results[0], Exception) else TechnicalResult(error=True)
        sentiment  = results[1] if not isinstance(results[1], Exception) else SentimentResult(error=True)
        macro      = results[2] if not isinstance(results[2], Exception) else MacroResult(error=True)

        # Calcular consensus
        biases = [
            technical.bias if not technical.error else "neutral",
            sentiment.bias if not sentiment.error else "neutral",
            macro.bias if not macro.error else "neutral",
        ]

        bullish_count = biases.count("bullish")
        bearish_count = biases.count("bearish")
        consensus_count = max(bullish_count, bearish_count)

        # Bias dominante
        if bullish_count > bearish_count:
            dominant = "bullish"
        elif bearish_count > bullish_count:
            dominant = "bearish"
        else:
            dominant = "neutral"

        # Risk assessment
        risk_assessment = "moderate"
        if hasattr(macro, 'risk_level') and not macro.error:
            risk_assessment = macro.risk_level

        # News impact
        news_impact = "low"
        if hasattr(sentiment, 'catalyst') and sentiment.catalyst:
            news_impact = "high"

        summary = (
            f"Technical: {technical.bias} | "
            f"Sentiment: {sentiment.bias} | "
            f"Macro: {macro.bias} | "
            f"Consensus: {consensus_count}/3"
        )

        return AgentsAnalysis(
            analysis_type="full",
            technical_bias=technical.bias if not technical.error else "neutral",
            sentiment_bias=sentiment.bias if not sentiment.error else "neutral",
            fundamental_bias=macro.bias if not macro.error else "neutral",
            news_impact=news_impact,
            risk_assessment=risk_assessment,
            consensus_count=consensus_count,
            formatted_summary=summary,
        )

    def technical_only(self, tech: TechnicalResult) -> AgentsAnalysis:
        """Resultado quando só o técnico foi executado (M15)."""
        return AgentsAnalysis(
            analysis_type="technical_only",
            technical_bias=tech.bias if not tech.error else "neutral",
            sentiment_bias="neutral",
            fundamental_bias="neutral",
            news_impact="low",
            risk_assessment="moderate",
            consensus_count=1 if not tech.error else 0,
            formatted_summary=f"Technical only: {tech.bias} (M15 mode)",
        )
