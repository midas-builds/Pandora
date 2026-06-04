# CONSELHO PANDORA — INTEGRAÇÃO NO HERMES TRADING SYSTEM
## Blueprint de Integração v1.0
### Como o IA Box Pandora Entra no Sistema Hermes Existente

---

> **Diagnóstico central:** O Hermes tem 3 Sub-Agentes que produzem **texto qualitativo** —
> `"technical_bias": "bullish"`, `"risk_assessment": "moderate"`.
> O Conselho Pandora substitui esses Sub-Agentes por 6 workers especializados que produzem
> **JSON quantitativo** — `"trend_score": 84`, `"reversal_risk": 14`, `"entropy_score": 12.4`.
> O Hermes LLM passa a receber dados mais ricos, mais estruturados e de consenso multi-modelo.
> **Isso não é adição de complexidade — é upgrade cirúrgico de qualidade.**

---

## ÍNDICE

1. [Diagnóstico: O que muda e por quê](#1-diagnóstico-o-que-muda-e-por-quê)
2. [Mapa de Substituição: Sub-Agentes → Pandora Workers](#2-mapa-de-substituição-sub-agentes--pandora-workers)
3. [Novo TimeSeal — Block 9: pandora_council](#3-novo-timeseal--block-9-pandora_council)
4. [pandora_council.py — O Módulo Central](#4-pandora_councilpy--o-módulo-central)
5. [Adaptar Workers ao TimeSeal](#5-adaptar-workers-ao-timeseal)
6. [Hermes Orchestrator — Mudanças](#6-hermes-orchestrator--mudanças)
7. [Prompts Hermes — Atualização](#7-prompts-hermes--atualização)
8. [16ª Validação no Rust Executor](#8-16ª-validação-no-rust-executor)
9. [8ª Flag na Loss Autopsy](#9-8ª-flag-na-loss-autopsy)
10. [Hardcoded Rules — Novos Padrões](#10-hardcoded-rules--novos-padrões)
11. [Banco de Dados — Novas Colunas](#11-banco-de-dados--novas-colunas)
12. [Redis — Novas Chaves](#12-redis--novas-chaves)
13. [Docker e Variáveis de Ambiente](#13-docker-e-variáveis-de-ambiente)
14. [Estrutura de Arquivos no Hermes](#14-estrutura-de-arquivos-no-hermes)
15. [Estratégia de Migração](#15-estratégia-de-migração)
16. [Prompt para o Agente no Antigravity](#16-prompt-para-o-agente-no-antigravity)

---

## 1. DIAGNÓSTICO: O QUE MUDA E POR QUÊ

### O Problema com os Sub-Agentes Atuais

Os 3 Sub-Agentes do Hermes são chamadas LLM de uso geral com contexto amplo e output não-estruturado:

```python
# Estado atual — sub_agents.py
# Sub-Agente Técnico produz:
{
    "technical_bias":   "bullish",     # string vaga
    "setup_quality":    "good",        # string relativa
    "risk_assessment":  "moderate",    # string subjetiva
}

# Sub-Agente Sentimento produz:
{
    "sentiment_bias":   "mixed",       # vaga
    "news_impact":      "low",         # relativa
}

# Sub-Agente Macro produz:
{
    "fundamental_bias": "neutral",     # subjetiva
    "macro_risk":       "elevated",    # imprecisa
}
```

**Problemas:**
- Strings qualitativas são difíceis de comparar entre ciclos
- Sem normalização: "bullish" pode significar coisas diferentes em momentos diferentes
- Um único modelo por chamada (sem consenso)
- Sem medição de divergência entre os agentes
- Sem controle de cache por fingerprint de mercado

### O Que Pandora Traz

```python
# Estado após integração — pandora_council block no TimeSeal
{
    "pandora_council": {
        # TrendWorker — GPT-4o primário, Qwen fallback
        "trend_score":          84,
        "trend_direction":      "bullish",
        "trend_exhaustion":     18,
        "trend_confidence":     81,

        # MomentumWorker — Qwen primário, DeepSeek fallback
        "momentum_score":       79,
        "momentum_acceleration": 74,
        "deceleration_risk":    16,
        "momentum_confidence":  76,

        # RegimeWorker — Claude Sonnet primário
        "regime_interpreted":   "TREND",
        "regime_confidence":    88,
        "regime_stability":     80,

        # ReversalWorker — DeepSeek primário
        "reversal_risk":        14,
        "fake_breakout_risk":   12,
        "exhaustion_probability": 19,
        "reversal_confidence":  83,

        # NewsWorker — Gemini 2.0 primário
        "macro_bias":           "risk_on",
        "news_impact":          11,
        "uncertainty":          18,
        "news_confidence":      72,

        # SentimentWorker — Claude Sonnet primário
        "sentiment_score":      67,
        "sentiment_state":      "optimistic",
        "contrarian_signal":    31,
        "sentiment_confidence": 74,

        # Entropy — Medição de divergência entre workers
        "entropy_score":        12.4,
        "entropy_state":        "aligned",   # unanimous|aligned|mixed|divergent|chaotic

        # Síntese do Conselho
        "council_direction":    "BUY",       # direção de consenso dos workers
        "council_confidence":   0.81,        # confiança normalizada 0-1
        "tier_suggestion":      7,           # sugestão de tier 0-9 para o Hermes

        # Meta
        "models_used":    ["gpt-4o","claude-sonnet","gemini-2.0","qwen-72b","deepseek-v3"],
        "prompt_versions": {"trend":"v1.2","momentum":"v1.1","regime":"v1.3",
                           "reversal":"v1.1","news":"v1.0","sentiment":"v1.2"},
        "cache_hit":      False,
        "latency_ms":     847,
        "pandora_version":"1.0"
    }
}
```

**Ganhos:**
- Scores numéricos comparáveis entre ciclos e entre ativos
- 5 modelos LLM em consenso (não 1)
- Entropy Score mede divergência interna do conselho
- Cache por fingerprint de mercado (Redis) → economiza custo
- Versão de prompt salva por trade → reprodutibilidade histórica
- Tier suggestion = recomendação quantitativa de agressividade

### Princípios que Permanecem Intactos

| Princípio Hermes | Como é preservado com Pandora |
|---|---|
| Technical Sub-Agent NÃO recebe ml_briefing | TrendWorker + MomentumWorker NÃO recebem ml_briefing |
| Hermes LLM toma a decisão final | Pandora sugere tier, Hermes decide |
| Rust Executor é soberano | Nova validação de entropy no pipeline |
| Regras hardcoded vêm de autopsias | Novos padrões Pandora alimentam as regras |
| LLMs nunca executam ordens | Pandora workers só produzem scores JSON |

---

## 2. MAPA DE SUBSTITUIÇÃO: SUB-AGENTES → PANDORA WORKERS

```
ANTES                              DEPOIS (Conselho Pandora)
─────────────────────────────────────────────────────────────
Sub-Agente Técnico & Fluxo    →   TrendWorker    (GPT-4o)
                               →   MomentumWorker (Qwen-72B)
                               →   ReversalWorker (DeepSeek-V3)

Sub-Agente Sentimento         →   SentimentWorker (Claude Sonnet)
& Notícias                    →   NewsWorker      (Gemini 2.0)

Sub-Agente Macro & Fundamentos→   RegimeWorker    (Claude Sonnet)
                                   (interpreta regime do ML Engine
                                    + dados macro do TimeSeal)
─────────────────────────────────────────────────────────────
3 Sub-Agentes genéricos        6 Workers especializados
Output: strings qualitativas   Output: JSON com scores 0-100
1 modelo por agente            5 modelos em roteamento dinâmico
Sem medição de divergência     Entropy Score detecta conflito
Sem cache de fingerprint       Redis cache 90s por market state
```

### Independência Preservada (Crítico)

```python
# TrendWorker e MomentumWorker NÃO recebem ml_briefing
# (mesma lógica do Technical Sub-Agent atual)
def to_trend_worker_context(timeseal: TimeSeal) -> dict:
    return {
        # Features técnicas calculadas PELO ML ENGINE (matemática)
        "adx":             timeseal.adx,              # do ml_output
        "ema_fast_slope":  timeseal.ema_fast_slope,
        "ema_slow_slope":  timeseal.ema_slow_slope,
        "structure":       timeseal.price_structure,
        "distance_vwap":   timeseal.vwap_distance_pct,
        # NÃO inclui: ml_briefing, direction_prob_up, regime
        # (independência de perspectiva garantida)
    }

# RegimeWorker PODE receber o regime label (para calibração contextual)
# mas NÃO recebe ml_briefing nem direction_prob
def to_regime_worker_context(timeseal: TimeSeal) -> dict:
    return {
        "adx":            timeseal.adx,
        "atr_vs_avg":     timeseal.atr_vs_avg,
        "volume_vs_avg":  timeseal.volume_vs_avg,
        "price_structure": timeseal.price_structure,
        "news_active":    timeseal.news_catalyst_near,
        # Pode receber o regime ML como âncora (não como instrução)
        "ml_regime_hint": timeseal.regime,  # âncora, não mandato
    }
```

---

## 3. NOVO TIMESEAL — BLOCK 9: pandora_council

### Atualizar `ml_engine/cex_intelligence/models/timeseal.py`

```python
# REMOVER — Block 9 antigo (agents_analysis)
# analysis_type: str = "full"
# consensus_count: int = 0
# technical_bias: str = "neutral"
# sentiment_bias: str = "neutral"
# news_impact: str = "low"
# fundamental_bias: str = "neutral"
# risk_assessment: str = "moderate"
# formatted_summary: str = ""

# ADICIONAR — Block 9 novo (pandora_council)
# ── TrendWorker ─────────────────────────────────────────
pandora_trend_score:          int   = 50
pandora_trend_direction:      str   = "neutral"   # bullish|bearish|neutral
pandora_trend_exhaustion:     int   = 50
pandora_trend_confidence:     int   = 50

# ── MomentumWorker ──────────────────────────────────────
pandora_momentum_score:       int   = 50
pandora_momentum_accel:       int   = 50
pandora_deceleration_risk:    int   = 50
pandora_momentum_confidence:  int   = 50

# ── RegimeWorker ────────────────────────────────────────
pandora_regime_interpreted:   str   = "unknown"
pandora_regime_confidence:    int   = 50
pandora_regime_stability:     int   = 50

# ── ReversalWorker ──────────────────────────────────────
pandora_reversal_risk:        int   = 50
pandora_fake_breakout_risk:   int   = 50
pandora_exhaustion_prob:      int   = 50
pandora_reversal_confidence:  int   = 50

# ── NewsWorker ──────────────────────────────────────────
pandora_macro_bias:           str   = "neutral"   # risk_on|risk_off|neutral
pandora_news_impact:          int   = 50
pandora_uncertainty:          int   = 50
pandora_news_confidence:      int   = 50

# ── SentimentWorker ─────────────────────────────────────
pandora_sentiment_score:      int   = 50
pandora_sentiment_state:      str   = "neutral"
pandora_contrarian_signal:    int   = 50
pandora_sentiment_confidence: int   = 50

# ── Entropy e Síntese do Conselho ───────────────────────
pandora_entropy_score:        float = 50.0
pandora_entropy_state:        str   = "mixed"     # unanimous|aligned|mixed|divergent|chaotic
pandora_council_direction:    str   = "neutral"   # BUY|SELL|neutral
pandora_council_confidence:   float = 0.50
pandora_tier_suggestion:      int   = 0

# ── Meta ────────────────────────────────────────────────
pandora_models_used:          list  = field(default_factory=list)
pandora_prompt_versions:      dict  = field(default_factory=dict)
pandora_cache_hit:            bool  = False
pandora_latency_ms:           int   = 0
pandora_version:              str   = "1.0"
pandora_enabled:              bool  = False        # False = Pandora offline/desativada
```

### Novos Métodos no TimeSeal

```python
def to_trend_worker_context(self) -> dict:
    """Para TrendWorker — SEM ml_briefing (independência garantida)."""
    return {
        "adx":            self.adx if hasattr(self, "adx") else 20.0,
        "ema_fast_slope": self.ema_fast_slope if hasattr(self, "ema_fast_slope") else 0.0,
        "ema_slow_slope": self.ema_slow_slope if hasattr(self, "ema_slow_slope") else 0.0,
        "structure":      getattr(self, "price_structure", "unknown"),
        "distance_vwap":  getattr(self, "vwap_distance_pct", 0.0),
        "adx_slope":      getattr(self, "adx_slope", 0.0),
    }

def to_momentum_worker_context(self) -> dict:
    """Para MomentumWorker — SEM ml_briefing."""
    return {
        "rsi":           getattr(self, "rsi", 50.0),
        "rsi_slope":     getattr(self, "rsi_slope", 0.0),
        "volume_delta":  getattr(self, "volume_ratio", 1.0),
        "price_vs_vwap": getattr(self, "vwap_distance_pct", 0.0),
        "macd_hist":     getattr(self, "macd_hist", 0.0),
        "momentum_slope": getattr(self, "momentum_slope", 0.0),
    }

def to_regime_worker_context(self) -> dict:
    """Para RegimeWorker — recebe regime ML como âncora, não como mandato."""
    return {
        "adx":            getattr(self, "adx", 20.0),
        "atr_vs_avg":     self.atr_vs_avg if hasattr(self, "atr_vs_avg") else 1.0,
        "volume_vs_avg":  getattr(self, "volume_ratio", 1.0),
        "price_structure": getattr(self, "price_structure", "unknown"),
        "news_active":    self.news_catalyst_near,
        "ml_regime_hint": self.regime,   # âncora contextual
    }

def to_reversal_worker_context(self) -> dict:
    """Para ReversalWorker — recebe indicadores de risco, sem direção."""
    return {
        "rsi":              getattr(self, "rsi", 50.0),
        "divergence":       getattr(self, "rsi_divergence", "none"),
        "volume_climax":    getattr(self, "volume_climax", False),
        "wick_ratio":       getattr(self, "wick_ratio", 0.3),
        "exhaustion_candles": getattr(self, "exhaustion_candles", 0),
        "vpin":             self.order_flow_toxicity_vpin,
        "conflict_score":   self.conflict_score,
    }

def to_news_worker_context(self) -> dict:
    """Para NewsWorker — dados macro e de notícias."""
    return {
        "headlines":         [self.top_headlines_summary] if self.top_headlines_summary else [],
        "upcoming_events":   list(self.economic_event_near.keys()) if self.economic_event_near else [],
        "vix_state":         self.vix_signal,
        "macro_bias_ml":     self.vix_level,
        "news_catalyst":     self.news_catalyst_near,
        "news_sentiment_ml": self.news_sentiment,
    }

def to_sentiment_worker_context(self) -> dict:
    """Para SentimentWorker — dados de sentimento de mercado."""
    return {
        "fear_greed":      self.fear_greed_index,
        "funding_rate":    self.funding_rate,
        "long_short_ratio": self.long_short_ratio,
        "social_volume":   "spike" if self.news_catalyst_near else "normal",
        "polymarket_bull": self.polymarket_bull_prob,
        "whale_activity":  self.whale_activity,
    }

def with_pandora_council(self, council_result: dict) -> "TimeSeal":
    """Popula os campos do Conselho Pandora no TimeSeal."""
    from dataclasses import replace
    return replace(self,
        pandora_trend_score=         council_result.get("trend_score", 50),
        pandora_trend_direction=     council_result.get("trend_direction", "neutral"),
        pandora_trend_exhaustion=    council_result.get("trend_exhaustion", 50),
        pandora_trend_confidence=    council_result.get("trend_confidence", 50),
        pandora_momentum_score=      council_result.get("momentum_score", 50),
        pandora_momentum_accel=      council_result.get("momentum_acceleration", 50),
        pandora_deceleration_risk=   council_result.get("deceleration_risk", 50),
        pandora_momentum_confidence= council_result.get("momentum_confidence", 50),
        pandora_regime_interpreted=  council_result.get("market_regime", "unknown"),
        pandora_regime_confidence=   council_result.get("regime_confidence", 50),
        pandora_regime_stability=    council_result.get("stability", 50),
        pandora_reversal_risk=       council_result.get("reversal_risk", 50),
        pandora_fake_breakout_risk=  council_result.get("fake_breakout_risk", 50),
        pandora_exhaustion_prob=     council_result.get("exhaustion_probability", 50),
        pandora_reversal_confidence= council_result.get("reversal_confidence", 50),
        pandora_macro_bias=          council_result.get("macro_bias", "neutral"),
        pandora_news_impact=         council_result.get("news_impact", 50),
        pandora_uncertainty=         council_result.get("uncertainty", 50),
        pandora_news_confidence=     council_result.get("news_confidence", 50),
        pandora_sentiment_score=     council_result.get("sentiment_score", 50),
        pandora_sentiment_state=     council_result.get("sentiment_state", "neutral"),
        pandora_contrarian_signal=   council_result.get("contrarian_signal", 50),
        pandora_sentiment_confidence=council_result.get("sentiment_confidence", 50),
        pandora_entropy_score=       council_result.get("entropy_score", 50.0),
        pandora_entropy_state=       council_result.get("entropy_state", "mixed"),
        pandora_council_direction=   council_result.get("council_direction", "neutral"),
        pandora_council_confidence=  council_result.get("council_confidence", 0.5),
        pandora_tier_suggestion=     council_result.get("tier_suggestion", 0),
        pandora_models_used=         council_result.get("models_used", []),
        pandora_prompt_versions=     council_result.get("prompt_versions", {}),
        pandora_cache_hit=           council_result.get("cache_hit", False),
        pandora_latency_ms=          council_result.get("latency_ms", 0),
        pandora_enabled=             True,
    )

def to_pandora_council_summary(self) -> str:
    """
    Gera resumo textual do Conselho Pandora para o Hermes LLM.
    Este texto vai no prompt do Hermes junto com o resto do TimeSeal.
    """
    if not self.pandora_enabled:
        return "[CONSELHO PANDORA: offline — análise qualitativa não disponível]"

    lines = [
        f"=== CONSELHO PANDORA (consenso multi-modelo) ===",
        f"Entropia do Conselho: {self.pandora_entropy_score:.1f}/100 [{self.pandora_entropy_state.upper()}]",
        f"Direção de Consenso: {self.pandora_council_direction} (conf={self.pandora_council_confidence:.2f})",
        f"Tier Sugerido: {self.pandora_tier_suggestion}/9",
        f"",
        f"TREND ({self.pandora_trend_direction}): score={self.pandora_trend_score} "
        f"exhaustion={self.pandora_trend_exhaustion} conf={self.pandora_trend_confidence}",
        f"MOMENTUM: score={self.pandora_momentum_score} "
        f"accel={self.pandora_momentum_accel} decel_risk={self.pandora_deceleration_risk}",
        f"REGIME: {self.pandora_regime_interpreted} "
        f"conf={self.pandora_regime_confidence} stability={self.pandora_regime_stability}",
        f"REVERSAL RISK: {self.pandora_reversal_risk}/100 "
        f"fake_breakout={self.pandora_fake_breakout_risk} exhaustion={self.pandora_exhaustion_prob}",
        f"MACRO/NEWS: bias={self.pandora_macro_bias} "
        f"impact={self.pandora_news_impact} uncertainty={self.pandora_uncertainty}",
        f"SENTIMENT: score={self.pandora_sentiment_score} "
        f"state={self.pandora_sentiment_state} contrarian={self.pandora_contrarian_signal}",
        f"",
        f"Latência: {self.pandora_latency_ms}ms | "
        f"Cache: {'HIT' if self.pandora_cache_hit else 'MISS'} | "
        f"Modelos: {', '.join(self.pandora_models_used)}",
        f"=================================================",
    ]
    return "\n".join(lines)
```

---

## 4. pandora_council.py — O MÓDULO CENTRAL

### Criar `hermes_orchestrator/src/pandora_council/council.py`

```python
# hermes_orchestrator/src/pandora_council/council.py

import asyncio, time, hashlib, json, os
from dataclasses import dataclass
from typing import Optional

from ..pandora_council.workers.trend_worker import TrendWorker
from ..pandora_council.workers.momentum_worker import MomentumWorker
from ..pandora_council.workers.regime_worker import RegimeWorker
from ..pandora_council.workers.reversal_worker import ReversalWorker
from ..pandora_council.workers.news_worker import NewsWorker
from ..pandora_council.workers.sentiment_worker import SentimentWorker
from ..pandora_council.entropy import EntropyEngine
from ..pandora_council.fusion import CouncilFusionEngine
from ..pandora_council.cache import PandoraCacheManager
from ...cex_intelligence.models.timeseal import TimeSeal

class PandoraCouncil:
    """
    O Conselho Pandora — substitui os 3 Sub-Agentes do Hermes.
    Orquestra 6 workers especializados em paralelo (asyncio.gather).
    Produz council_result dict que popula Block 9 do TimeSeal.
    """

    def __init__(self, redis_client, config: dict):
        self.redis     = redis_client
        self.config    = config
        self.cache     = PandoraCacheManager(redis_client, ttl=config.get("cache_ttl_sec", 90))
        self.entropy   = EntropyEngine()
        self.fusion    = CouncilFusionEngine()
        self.timeout   = config.get("timeout_sec", 2.5)

        # Workers (todos com temperatura 0.0)
        self.workers = {
            "trend":     TrendWorker(config),
            "momentum":  MomentumWorker(config),
            "regime":    RegimeWorker(config),
            "reversal":  ReversalWorker(config),
            "news":      NewsWorker(config),
            "sentiment": SentimentWorker(config),
        }

    async def consult(self, timeseal: TimeSeal) -> dict:
        """
        Consulta o Conselho completo.
        Retorna council_result para TimeSeal.with_pandora_council().
        """
        start = time.monotonic()

        # Monta contextos por worker (cada um recebe apenas o que precisa)
        contexts = {
            "trend":     timeseal.to_trend_worker_context(),
            "momentum":  timeseal.to_momentum_worker_context(),
            "regime":    timeseal.to_regime_worker_context(),
            "reversal":  timeseal.to_reversal_worker_context(),
            "news":      timeseal.to_news_worker_context(),
            "sentiment": timeseal.to_sentiment_worker_context(),
        }

        # Verifica cache antes de chamar APIs
        market_state = self._extract_market_state(timeseal)
        cached = self.cache.get_all(contexts, market_state)
        if cached and len(cached) == 6:
            # Cache completo — monta resultado sem chamar LLMs
            result = self._build_council_result(cached, from_cache=True)
            result["latency_ms"] = int((time.monotonic() - start) * 1000)
            return result

        # Identifica tier atual para roteamento de modelo
        current_tier = self._estimate_tier_from_timeseal(timeseal)

        # Chama todos os workers em paralelo (asyncio.gather)
        tasks = {
            name: asyncio.create_task(
                asyncio.wait_for(
                    self.workers[name].analyze(contexts[name], tier=current_tier),
                    timeout=self.timeout
                )
            )
            for name in self.workers
        }

        raw_results = {}
        for name, task in tasks.items():
            try:
                raw_results[name] = await task
            except asyncio.TimeoutError:
                # Timeout → usa valores neutros (não bloqueia o ciclo)
                raw_results[name] = self.workers[name].neutral_output()
            except Exception as e:
                raw_results[name] = self.workers[name].neutral_output()

        # Salva no cache (apenas resultados não-neutros)
        self.cache.set_all(raw_results, contexts, market_state)

        # Monta resultado do conselho
        result = self._build_council_result(raw_results, from_cache=False)
        result["latency_ms"] = int((time.monotonic() - start) * 1000)
        return result

    def _build_council_result(self, worker_results: dict, from_cache: bool) -> dict:
        # Entropy Score — mede divergência interna do conselho
        entropy = self.entropy.calculate(worker_results)

        # Fusion — pondera scores por regime e calcula direção de consenso
        fusion  = self.fusion.synthesize(worker_results, entropy)

        return {
            # TrendWorker
            "trend_score":          worker_results["trend"].get("trend_score", 50),
            "trend_direction":      worker_results["trend"].get("direction", "neutral"),
            "trend_exhaustion":     worker_results["trend"].get("exhaustion", 50),
            "trend_confidence":     worker_results["trend"].get("confidence", 50),

            # MomentumWorker
            "momentum_score":       worker_results["momentum"].get("momentum_score", 50),
            "momentum_acceleration":worker_results["momentum"].get("acceleration", 50),
            "deceleration_risk":    worker_results["momentum"].get("deceleration_risk", 50),
            "momentum_confidence":  worker_results["momentum"].get("confidence", 50),

            # RegimeWorker
            "market_regime":        worker_results["regime"].get("regime", "unknown"),
            "regime_confidence":    worker_results["regime"].get("regime_confidence", 50),
            "stability":            worker_results["regime"].get("stability", 50),

            # ReversalWorker
            "reversal_risk":        worker_results["reversal"].get("reversal_risk", 50),
            "fake_breakout_risk":   worker_results["reversal"].get("fake_breakout_risk", 50),
            "exhaustion_probability":worker_results["reversal"].get("exhaustion_probability", 50),
            "reversal_confidence":  worker_results["reversal"].get("confidence", 50),

            # NewsWorker
            "macro_bias":           worker_results["news"].get("macro_bias", "neutral"),
            "news_impact":          worker_results["news"].get("news_impact", 50),
            "uncertainty":          worker_results["news"].get("uncertainty", 50),
            "news_confidence":      worker_results["news"].get("confidence", 50),

            # SentimentWorker
            "sentiment_score":      worker_results["sentiment"].get("sentiment_score", 50),
            "sentiment_state":      worker_results["sentiment"].get("sentiment_state", "neutral"),
            "contrarian_signal":    worker_results["sentiment"].get("contrarian_signal", 50),
            "sentiment_confidence": worker_results["sentiment"].get("confidence", 50),

            # Entropy
            "entropy_score":        entropy["entropy_score"],
            "entropy_state":        entropy["entropy_state"],

            # Síntese
            "council_direction":    fusion["direction"],
            "council_confidence":   fusion["confidence"],
            "tier_suggestion":      fusion["tier_suggestion"],

            # Meta
            "models_used":          fusion["models_used"],
            "prompt_versions":      fusion["prompt_versions"],
            "cache_hit":            from_cache,
            "pandora_version":      "1.0",
        }

    def _extract_market_state(self, ts: TimeSeal) -> dict:
        """Market state para fingerprint de cache (inclui contexto, não só features)."""
        return {
            "session":    ts.session_state,
            "spread":     "tight",   # simplificado — pode expandir
            "regime":     ts.regime,
            "macro_bias": ts.vix_signal,
        }

    def _estimate_tier_from_timeseal(self, ts: TimeSeal) -> int:
        """Estima tier atual do TimeSeal para roteamento de modelo (0=baixo, 9=alto)."""
        # Usa confidence do ML Engine como proxy antes do Pandora calcular
        conf = ts.regime_confidence
        if conf >= 0.90: return 8
        if conf >= 0.80: return 6
        if conf >= 0.70: return 4
        return 2
```

### Criar `hermes_orchestrator/src/pandora_council/entropy.py`

```python
# hermes_orchestrator/src/pandora_council/entropy.py
import numpy as np

class EntropyEngine:
    """
    Mede quão contraditório está o Conselho Pandora.
    Alta entropy = workers discordantes = Hermes deve ser mais cauteloso.
    """

    TIER_PENALTIES = {
        "unanimous":  0,
        "aligned":    0,
        "mixed":     -1,
        "divergent": -2,
        "chaotic":   -4,
    }

    def calculate(self, workers: dict) -> dict:
        # Confidências de todos os workers
        confidences = [
            workers["trend"].get("confidence", 50),
            workers["momentum"].get("confidence", 50),
            workers["regime"].get("regime_confidence", 50),
            workers["reversal"].get("confidence", 50),
            workers["news"].get("confidence", 50),
            workers["sentiment"].get("confidence", 50),
        ]

        # Scores direcionais (normalizados 0-1)
        directional = [
            workers["trend"].get("trend_score", 50) / 100,
            workers["momentum"].get("momentum_score", 50) / 100,
            (100 - workers["reversal"].get("reversal_risk", 50)) / 100,
        ]

        conf_std = float(np.std(confidences))
        dir_std  = float(np.std(directional))

        # Entropy: 0=unânime, 100=caótico
        entropy_score = min(100.0, conf_std * 0.4 + dir_std * 100 * 0.6)

        state = (
            "unanimous" if entropy_score < 8 else
            "aligned"   if entropy_score < 20 else
            "mixed"     if entropy_score < 40 else
            "divergent" if entropy_score < 65 else
            "chaotic"
        )

        return {
            "entropy_score":     round(entropy_score, 1),
            "entropy_state":     state,
            "confidence_spread": round(conf_std, 1),
            "directional_spread":round(dir_std, 3),
            "tier_penalty":      self.TIER_PENALTIES[state],
        }
```

### Criar `hermes_orchestrator/src/pandora_council/fusion.py`

```python
# hermes_orchestrator/src/pandora_council/fusion.py

SCORE_TO_TIER = [
    (20, 0), (30, 1), (40, 2), (50, 3), (60, 4),
    (70, 5), (80, 6), (88, 7), (94, 8), (101, 9),
]

REGIME_WEIGHTS = {
    "TREND": {
        "trend_score":        0.25,
        "momentum_score":     0.22,
        "regime_confidence":  0.18,
        "stability":          0.10,
        "reversal_risk":     -0.12,
        "news_impact":       -0.06,
        "uncertainty":       -0.07,
    },
    "RANGE": {
        "trend_score":        0.08,
        "momentum_score":     0.15,
        "stability":          0.22,
        "reversal_risk":     -0.25,
        "regime_confidence":  0.15,
        "news_impact":       -0.08,
        "uncertainty":       -0.07,
    },
    "NEWS_EVENT": {
        "news_impact":       -0.38,
        "uncertainty":       -0.28,
        "trend_score":        0.15,
        "momentum_score":     0.12,
        "stability":          0.07,
    },
}

from config.prompt_registry import PROMPT_REGISTRY
from providers.router import WORKER_ROUTING

class CouncilFusionEngine:
    def synthesize(self, workers: dict, entropy: dict) -> dict:
        regime = workers["regime"].get("regime", "TREND")
        weights = REGIME_WEIGHTS.get(regime, REGIME_WEIGHTS["TREND"])

        scores = {
            "trend_score":       workers["trend"].get("trend_score", 50),
            "momentum_score":    workers["momentum"].get("momentum_score", 50),
            "regime_confidence": workers["regime"].get("regime_confidence", 50),
            "stability":         workers["regime"].get("stability", 50),
            "reversal_risk":     workers["reversal"].get("reversal_risk", 50),
            "news_impact":       workers["news"].get("news_impact", 50),
            "uncertainty":       workers["news"].get("uncertainty", 50),
        }

        base_score = sum(scores.get(k, 50) * w for k, w in weights.items())
        entropy_pen = {
            "unanimous": 0, "aligned": 0, "mixed": -5,
            "divergent":-12, "chaotic": -30
        }.get(entropy["entropy_state"], -5)

        final_score = max(0.0, min(100.0, base_score + entropy_pen))

        # Tier suggestion
        tier = 0
        for threshold, t in SCORE_TO_TIER:
            if final_score < threshold:
                tier = t
                break

        # Direção de consenso
        trend_dir   = workers["trend"].get("direction", "neutral")
        momentum_ok = workers["momentum"].get("momentum_score", 50) > 60
        reversal_ok = workers["reversal"].get("reversal_risk", 50) < 40
        news_ok     = workers["news"].get("macro_bias", "neutral") != "risk_off"

        direction = "neutral"
        if trend_dir == "bullish" and momentum_ok and reversal_ok and news_ok:
            direction = "BUY"
        elif trend_dir == "bearish" and momentum_ok:
            direction = "SELL"

        # Confiança normalizada
        avg_confidence = (
            workers["trend"].get("confidence", 50) +
            workers["momentum"].get("confidence", 50) +
            workers["reversal"].get("confidence", 50)
        ) / 300.0   # normaliza para 0-1

        return {
            "direction":       direction,
            "confidence":      round(avg_confidence, 3),
            "tier_suggestion": tier,
            "final_score":     round(final_score, 1),
            "models_used":     self._collect_models(),
            "prompt_versions": PROMPT_REGISTRY,
        }

    def _collect_models(self) -> list:
        return list({v["primary"] for v in WORKER_ROUTING.values()} |
                    {v["fallback"] for v in WORKER_ROUTING.values()})
```

### Criar `hermes_orchestrator/src/pandora_council/cache.py`

```python
# hermes_orchestrator/src/pandora_council/cache.py
import hashlib, json, time

class PandoraCacheManager:
    def __init__(self, redis, ttl: int = 90):
        self.redis = redis
        self.ttl   = ttl

    def _fingerprint(self, features: dict, market_state: dict) -> str:
        quantized = {k: round(v, 2) if isinstance(v, float) else v
                     for k, v in sorted(features.items())}
        payload = {"features": quantized, "market_state": market_state}
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:12]

    def get_all(self, contexts: dict, market_state: dict) -> dict | None:
        results = {}
        for worker, ctx in contexts.items():
            fp  = self._fingerprint(ctx, market_state)
            key = f"pandora:{worker}:{fp}"
            cached = self.redis.get(key)
            if cached:
                results[worker] = json.loads(cached)
            else:
                return None   # cache parcial não conta
        return results

    def set_all(self, results: dict, contexts: dict, market_state: dict):
        for worker, result in results.items():
            fp  = self._fingerprint(contexts[worker], market_state)
            key = f"pandora:{worker}:{fp}"
            self.redis.setex(key, self.ttl, json.dumps(result))
```

---

## 5. ADAPTAR WORKERS AO TIMESEAL

Os workers do Pandora recebem dicionários simples (já mapeados pelos métodos do TimeSeal).
Cada worker chama sua API LLM com o prompt hardcoded e retorna JSON.

### Estrutura base (`hermes_orchestrator/src/pandora_council/workers/base_worker.py`)

```python
# hermes_orchestrator/src/pandora_council/workers/base_worker.py
import asyncio, os
from abc import ABC, abstractmethod
from ..providers.router import get_provider

class BaseWorker(ABC):
    TEMPERATURE  = 0.0
    MAX_TOKENS   = 150
    TIMEOUT_SEC  = 2.5
    RETRY_MAX    = 2

    def __init__(self, config: dict):
        self.config = config

    async def analyze(self, context: dict, tier: int = 4) -> dict:
        prompt_text = self._load_prompt()
        user_msg    = f"INPUT: {context}"
        provider, validator_provider = get_provider(self.worker_name, tier)

        for attempt in range(self.RETRY_MAX + 1):
            try:
                response = await asyncio.wait_for(
                    self._call_llm(provider, prompt_text, user_msg),
                    timeout=self.TIMEOUT_SEC
                )
                parsed = self._parse_and_validate(response)
                if parsed:
                    return parsed
            except Exception:
                if attempt == self.RETRY_MAX:
                    # Esgotou tentativas → fallback para modelo secundário
                    try:
                        fallback_resp = await asyncio.wait_for(
                            self._call_llm(validator_provider, prompt_text, user_msg),
                            timeout=self.TIMEOUT_SEC
                        )
                        parsed = self._parse_and_validate(fallback_resp)
                        if parsed:
                            return parsed
                    except Exception:
                        pass
        return self.neutral_output()

    def _load_prompt(self) -> str:
        prompt_path = os.path.join(
            os.path.dirname(__file__), "..", "prompts",
            f"{self.worker_name}.prompt"
        )
        with open(prompt_path, "r") as f:
            return f.read()

    @property
    @abstractmethod
    def worker_name(self) -> str: ...

    @abstractmethod
    def neutral_output(self) -> dict: ...

    @abstractmethod
    def _parse_and_validate(self, response: str) -> dict | None: ...

    async def _call_llm(self, provider: str, system: str, user: str) -> str:
        from ..providers import get_client
        client = get_client(provider)
        return await client.complete(system=system, user=user,
                                     temperature=self.TEMPERATURE,
                                     max_tokens=self.MAX_TOKENS)
```

### Roteamento de Providers (`hermes_orchestrator/src/pandora_council/providers/router.py`)

```python
# hermes_orchestrator/src/pandora_council/providers/router.py

WORKER_ROUTING = {
    "trend":     {"primary": "gpt-4o",        "fallback": "qwen-72b"},
    "momentum":  {"primary": "qwen-72b",      "fallback": "deepseek-v3"},
    "regime":    {"primary": "claude-sonnet", "fallback": "gpt-4o-mini"},
    "reversal":  {"primary": "deepseek-v3",   "fallback": "qwen-72b"},
    "news":      {"primary": "gemini-2.0",    "fallback": "gpt-4o"},
    "sentiment": {"primary": "claude-sonnet", "fallback": "gemini-2.0"},
}

def get_provider(worker: str, tier: int) -> tuple[str, str | None]:
    route = WORKER_ROUTING[worker]
    if tier <= 3:
        return route["fallback"], None           # tier baixo → só fallback (economiza)
    elif tier <= 6:
        return route["primary"], None            # tier médio → primário
    else:
        return route["primary"], route["fallback"]  # tier alto → primário + validador
```

---

## 6. HERMES ORCHESTRATOR — MUDANÇAS

### Atualizar `hermes_orchestrator/src/orchestrator.py`

```python
# hermes_orchestrator/src/orchestrator.py — DIFF

# ANTES (remover):
# from .sub_agents import SubAgents
# self.sub_agents = SubAgents(config)

# DEPOIS (adicionar):
from .pandora_council.council import PandoraCouncil
self.pandora = PandoraCouncil(redis_client=redis, config=pandora_config)

# ── run_analysis_cycle — MUDANÇA CENTRAL ──────────────────────────────

async def run_analysis_cycle(self, symbol: str, timeframe: str):
    ts_raw   = await redis.hgetall(f"hermes:ml_signals:{symbol}")
    timeseal = TimeSeal.from_redis_dict(ts_raw)

    # Pré-veto programático (sem mudança — continua igual)
    veto = await self.pre_llm_veto_check(timeseal)
    if veto.blocked:
        await self._save_rejected_signal(symbol, timeframe, veto)
        await self._publish_heartbeat()
        return

    # ── PANDORA COUNCIL (substitui asyncio.gather dos Sub-Agentes) ──
    if os.environ.get("PANDORA_ENABLED", "true").lower() == "true":
        council_result = await self.pandora.consult(timeseal)
        timeseal = timeseal.with_pandora_council(council_result)

        # Entropy caótica → rejeitar imediatamente (equivale ao CHAOTIC regime)
        if timeseal.pandora_entropy_state == "chaotic":
            await self._save_rejected_signal(
                symbol, timeframe,
                VetoResult(blocked=True,
                           reason="PANDORA_ENTROPY_CHAOTIC",
                           entropy_score=timeseal.pandora_entropy_score)
            )
            await self._publish_heartbeat()
            return

    else:
        # Pandora offline → usa fallback dos Sub-Agentes originais
        if self._should_run_full_analysis(timeframe):
            results = await asyncio.gather(
                self.sub_agents.technical_analysis(timeseal.to_technical_agent_context()),
                self.sub_agents.sentiment_analysis(timeseal.to_sentiment_agent_context()),
                self.sub_agents.macro_analysis(timeseal.to_macro_agent_context()),
                return_exceptions=True
            )
            agents_result = self.sub_agents.merge_results(results)
        else:
            tech = await self.sub_agents.technical_analysis(
                timeseal.to_technical_agent_context()
            )
            agents_result = self.sub_agents.technical_only(tech)
        timeseal = timeseal.with_agents_analysis(agents_result)

    # ── RAG, Hardcoded Rules, Hermes LLM — sem mudança ───────────────
    rag_memory, rag_autopsy = await asyncio.gather(
        self.rag_manager.query_similar_trades(symbol, timeframe, timeseal.regime),
        self.rag_manager.query_loss_patterns(...)
    )
    hr = await self.hardcoded_rules_engine.check(timeseal)
    if hr.blocked:
        await self._save_rejected_signal(symbol, timeframe, hr)
        await self._publish_heartbeat()
        return
    timeseal = timeseal.with_rag_context(rag_memory, rag_autopsy, hr)

    model    = self._select_model(timeframe)
    decision = await self.hermes_llm.decide(timeseal, model=model)
    timeseal = timeseal.with_hermes_decision(decision)

    if decision.side != "NEUTRAL" and decision.confidence >= MIN_CONFIDENCE:
        await redis.xadd("hermes:signals", timeseal.to_redis_dict(), maxlen=100)

    await db.save_signal(timeseal, executed=(decision.side != "NEUTRAL"))
    await self._publish_heartbeat()
    await self.shared_memory_writer.write_state(timeseal)
```

---

## 7. PROMPTS HERMES — ATUALIZAÇÃO

### Atualizar `hermes_orchestrator/prompts/system_m30plus.txt`

Adicionar a seção abaixo **após** a seção de RAG e **antes** da seção de decisão:

```
=== CONSELHO PANDORA — COMO INTERPRETAR ===

Você receberá um bloco "CONSELHO PANDORA" no contexto. Ele representa o consenso
de 6 especialistas LLM (cada um analisando apenas sua área) com 5 modelos diferentes.

REGRAS DE INTERPRETAÇÃO:

1. ENTROPY STATE — É o indicador mais importante do conselho:
   - "unanimous" ou "aligned": conselho coeso → você pode confiar nos scores
   - "mixed": discordância moderada → seja mais exigente no confidence threshold
   - "divergent": alta discordância → reduza o tamanho da posição sugerido
   - "chaotic": sistema contraditório → você NUNCA deve entrar (já bloqueado programaticamente)

2. TIER SUGGESTION — Recomendação quantitativa de agressividade (0-9):
   - É uma sugestão, não uma ordem. Você pode divergir justificadamente.
   - Se o ML Engine e o Conselho Pandora concordam no tier → alta convicção
   - Se divergem em mais de 3 tiers → explique a divergência em seu reasoning

3. REVERSAL RISK — Trate como sinal de alerta, não de bloqueio:
   - > 65: mencionar no reasoning, reduzir size
   - > 80: apenas entrar se todos os outros indicadores forem excepcionais

4. COUNCIL DIRECTION vs ML DIRECTION:
   - Se concordam: bônus de convicção (+0.05 no confidence)
   - Se divergem: você DEVE explicar qual análise está sobrepesando e por quê

5. MODELOS E LATÊNCIA:
   - Se cache_hit=true: scores são de um mercado similar recente (<=90s atrás)
   - Se latency_ms > 2000: um ou mais workers teve timeout, trate como dado parcial
   - Se pandora_enabled=false: ignore o bloco e decida com ML Engine + RAG apenas

6. O CONSELHO NÃO EXECUTA — apenas você decide. Use os scores como uma segunda
   opinião quantitativa especializada, não como instrução automática.

Você tem acesso ao banco de dados via mcp_hermes_db_query. Use quando necessário:
- SELECT pandora_tier_at_entry, pandora_entropy_at_entry, result FROM trades
  WHERE pandora_council_direction = 'BUY' AND regime = '{regime_atual}'
  ORDER BY opened_at DESC LIMIT 20;
  (para entender como o Conselho se saiu em situações similares)
```

### Atualizar `hermes_orchestrator/prompts/system_subagent_technical.txt`

```
NOTA: Este Sub-Agente é utilizado como FALLBACK quando o Conselho Pandora está offline
(PANDORA_ENABLED=false). Em operação normal, o Conselho Pandora substitui este e os
demais Sub-Agentes com análise mais especializada e multi-modelo.
```

### Como o `to_hermes_full_prompt()` do TimeSeal precisa mudar

```python
# ml_engine/cex_intelligence/models/timeseal.py
def to_hermes_full_prompt(self) -> str:
    # ... bloco existente (oracle, ml_output, etc.) ...

    # ADICIONAR no final, antes do bloco de decisão:
    sections = [
        # ... seções existentes ...
        self.to_pandora_council_summary(),   # NOVO — bloco do conselho
        # ... seção de decisão ...
    ]
    return "\n\n".join(sections)
```

---

## 8. 16ª VALIDAÇÃO NO RUST EXECUTOR

### Atualizar `rust_executor/src/validation/pipeline.rs`

```rust
// rust_executor/src/validation/pipeline.rs
// Adicionar como validação 16 (após as 15 existentes)

// 16. Pandora Entropy Check
if let Some(entropy_state) = signal.get("pandora_entropy_state").and_then(|v| v.as_str()) {
    match entropy_state {
        "chaotic" => {
            // Entropy caótica → bloquear completamente
            return reject("pandora_entropy", "council_chaotic");
        }
        "divergent" => {
            // Entropy divergente → reduzir tamanho silenciosamente
            adj_size = (adj_size * 0.65).max(0.1_f64.min(adj_size));
        }
        _ => {} // aligned, mixed, unanimous → OK
    }
}

// 16b. Pandora Tier vs Hermes Decision Coherence
if let (Some(pandora_tier), Some(hermes_conf)) = (
    signal.get("pandora_tier_suggestion").and_then(|v| v.as_i64()),
    signal.get("confidence").and_then(|v| v.as_f64()),
) {
    // Se Pandora sugere tier 0-2 mas Hermes tem confiança alta → penalizar size
    if pandora_tier <= 2 && hermes_conf > 0.85 {
        adj_size = (adj_size * 0.75).max(0.1_f64.min(adj_size));
        tracing::warn!(
            pandora_tier = pandora_tier,
            hermes_conf = hermes_conf,
            "Hermes e Pandora divergem — reduzindo size 25%"
        );
    }
}
```

### Atualizar `rust_executor/src/signal/receiver.rs`

```rust
// Adicionar extração dos campos Pandora no parsing do TimeSeal
pub struct TradingSignal {
    // ... campos existentes ...
    pub pandora_entropy_state:     Option<String>,
    pub pandora_tier_suggestion:   Option<i64>,
    pub pandora_council_direction: Option<String>,
    pub pandora_enabled:           bool,
    pub pandora_reversal_risk:     Option<i64>,
}
```

---

## 9. 8ª FLAG NA LOSS AUTOPSY

### Atualizar `hermes_orchestrator/src/loss_autopsy.py`

```python
# hermes_orchestrator/src/loss_autopsy.py

async def perform_autopsy(self, signal: TimeSeal, result) -> LossAutopsy:
    flags = []

    # P1–P7: flags existentes (sem mudança) ...

    # P8 — NOVO: Entropy do Conselho Pandora estava alta na entrada?
    if signal.pandora_enabled:
        if signal.pandora_entropy_state in ("divergent", "chaotic"):
            flags.append("pandora_entropy_high_at_entry")

        # P9 — NOVO: Conselho divergia da decisão final do Hermes?
        if (signal.pandora_council_direction != "neutral" and
            signal.pandora_council_direction != result.side):
            flags.append("pandora_council_disagreed_with_hermes")

        # P10 — NOVO: ReversalWorker sinalizou risco alto?
        if signal.pandora_reversal_risk > 65:
            flags.append("pandora_high_reversal_risk_ignored")

    return LossAutopsy(
        # ... campos existentes ...
        pandora_entropy_at_entry=    signal.pandora_entropy_score,
        pandora_tier_suggestion=     signal.pandora_tier_suggestion,
        pandora_council_direction=   signal.pandora_council_direction,
        pandora_reversal_risk=       signal.pandora_reversal_risk,
        pandora_entropy_state=       signal.pandora_entropy_state,
        warning_flags=               flags,
    )
```

---

## 10. HARDCODED RULES — NOVOS PADRÕES

O `HardcodedRulesEngine` começa a detectar padrões dos novos campos Pandora:

```python
# hermes_orchestrator/src/hardcoded_rules_engine.py

async def analyze_pattern(self, autopsy: LossAutopsy):
    """Detecta novos padrões com campos Pandora."""
    patterns = await db.get_autopsy_patterns(
        symbol=autopsy.symbol,
        regime=autopsy.ml_regime,
        min_occurrences=20
    )
    for pattern in patterns:
        if pattern.accuracy >= 0.78 and not await self._rule_exists(pattern):
            await self._propose_rule_via_telegram(pattern)

# Novos padrões que o sistema passa a detectar automaticamente:
# "pandora_entropy_high_at_entry + loss"  → regra pandora_entropy_divergent_block_v1
# "pandora_reversal_risk > 70 + loss"     → regra pandora_high_reversal_block_v1
# "pandora_council_disagreed + loss"      → regra pandora_hermes_divergence_block_v1

# Exemplo de regra codificada gerada:
# {
#   "rule_name": "pandora_entropy_divergent_block_v1",
#   "rule_source_flag": "pandora_entropy_high_at_entry",
#   "rule_condition_json": {
#     "pandora_entropy_state": {"$in": ["divergent", "chaotic"]},
#     "regime": {"$in": ["ranging_low_vol", "ranging_high_vol"]}
#   },
#   "accuracy_pct": 0.81,
#   "sample_size": 34
# }
```

### Atualizar `rust_executor/src/validation/hardcoded_rules.rs`

```rust
// Adicionar verificação dos campos Pandora nas regras hardcoded
fn matches_condition(signal: &TradingSignal, condition: &serde_json::Value) -> bool {
    // ... lógica existente ...

    // Novos campos Pandora disponíveis para regras:
    // "pandora_entropy_state", "pandora_tier_suggestion",
    // "pandora_reversal_risk", "pandora_council_direction"

    if let Some(entropy_cond) = condition.get("pandora_entropy_state") {
        let signal_entropy = signal.pandora_entropy_state.as_deref().unwrap_or("unknown");
        if !matches_string_condition(signal_entropy, entropy_cond) {
            return false;
        }
    }
    // ... etc
    true
}
```

---

## 11. BANCO DE DADOS — NOVAS COLUNAS

### Atualizar `scripts/init_db.sql`

```sql
-- Adicionar em ALTER TABLE trades (ou na criação inicial):
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_tier_at_entry       INT;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_entropy_at_entry    DOUBLE PRECISION;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_entropy_state_entry VARCHAR(20);
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_council_direction   VARCHAR(10);
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_trend_score_entry   INT;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_reversal_risk_entry INT;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_confidence_entry    DOUBLE PRECISION;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_cache_hit           BOOLEAN DEFAULT FALSE;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_latency_ms          INT;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_prompt_versions     JSONB;

-- Mesmas colunas em shadow_trades
ALTER TABLE shadow_trades ADD COLUMN IF NOT EXISTS pandora_tier_at_entry     INT;
ALTER TABLE shadow_trades ADD COLUMN IF NOT EXISTS pandora_entropy_at_entry  DOUBLE PRECISION;
ALTER TABLE shadow_trades ADD COLUMN IF NOT EXISTS pandora_council_direction VARCHAR(10);

-- Adicionar em loss_autopsy
ALTER TABLE loss_autopsy ADD COLUMN IF NOT EXISTS pandora_entropy_at_entry   DOUBLE PRECISION;
ALTER TABLE loss_autopsy ADD COLUMN IF NOT EXISTS pandora_tier_suggestion     INT;
ALTER TABLE loss_autopsy ADD COLUMN IF NOT EXISTS pandora_council_direction   VARCHAR(10);
ALTER TABLE loss_autopsy ADD COLUMN IF NOT EXISTS pandora_reversal_risk       INT;
ALTER TABLE loss_autopsy ADD COLUMN IF NOT EXISTS pandora_entropy_state       VARCHAR(20);

-- Nova View: Performance do Conselho Pandora
CREATE OR REPLACE VIEW pandora_council_effectiveness AS
SELECT
    pandora_council_direction,
    pandora_entropy_state_entry,
    pandora_tier_at_entry,
    COUNT(*)                                             AS total_trades,
    ROUND(AVG(CASE WHEN result='WIN' THEN 1.0 ELSE 0.0 END)::NUMERIC, 3) AS win_rate,
    ROUND(AVG(pnl_pct)::NUMERIC, 4)                     AS avg_pnl_pct,
    ROUND(AVG(pandora_entropy_at_entry)::NUMERIC, 2)    AS avg_entropy
FROM trades
WHERE pandora_tier_at_entry IS NOT NULL
  AND status = 'closed'
GROUP BY pandora_council_direction, pandora_entropy_state_entry, pandora_tier_at_entry
ORDER BY win_rate DESC;

-- Nova View: Pandora vs Hermes concordância
CREATE OR REPLACE VIEW pandora_hermes_alignment AS
SELECT
    CASE WHEN pandora_council_direction = side THEN 'ALIGNED' ELSE 'DIVERGENT' END AS alignment,
    pandora_entropy_state_entry,
    COUNT(*)                                                              AS trades,
    ROUND(AVG(CASE WHEN result='WIN' THEN 1.0 ELSE 0.0 END)::NUMERIC,3) AS win_rate,
    ROUND(AVG(pnl_pct)::NUMERIC, 4)                                      AS avg_pnl
FROM trades
WHERE pandora_council_direction IS NOT NULL
  AND status = 'closed'
GROUP BY alignment, pandora_entropy_state_entry
ORDER BY win_rate DESC;
```

### Novo índice

```sql
CREATE INDEX IF NOT EXISTS idx_trades_pandora_entropy
    ON trades (pandora_entropy_state_entry, pandora_tier_at_entry);
```

---

## 12. REDIS — NOVAS CHAVES

```
hermes:pandora_council:{symbol}    Hash TTL 3min
  → Último resultado do Conselho por símbolo (para debug e monitoramento)

hermes:pandora_entropy:{symbol}    Hash TTL 3min
  → Apenas o entropy score + state (acesso rápido pelo Rust Executor se necessário)

hermes:pandora_stats               Hash TTL 24h
  → Estatísticas: total_calls, cache_hits, avg_latency, timeout_count por worker

Format de hermes:pandora_council:btcusdt:
{
  "entropy_score":     "12.4",
  "entropy_state":     "aligned",
  "council_direction": "BUY",
  "council_confidence":"0.81",
  "tier_suggestion":   "7",
  "trend_score":       "84",
  "reversal_risk":     "14",
  "momentum_score":    "79",
  "latency_ms":        "847",
  "cache_hit":         "false",
  "updated_at_ms":     "1745769750123"
}
```

---

## 13. DOCKER E VARIÁVEIS DE AMBIENTE

### Atualizar `.env.example`

```bash
# ═══════════════════════════════════════════════════════
# CONSELHO PANDORA — IA Box
# ═══════════════════════════════════════════════════════
PANDORA_ENABLED=true

# APIs de LLM (Pandora usa 5 modelos com roteamento)
# ANTHROPIC_API_KEY já está definido acima — reutilizado pelo Pandora
# Chaves adicionais para os outros modelos:
PANDORA_OPENAI_API_KEY=sk-...        # TrendWorker (GPT-4o)
PANDORA_GEMINI_API_KEY=...           # NewsWorker (Gemini 2.0)
PANDORA_OPENROUTER_API_KEY=sk-or-... # Qwen-72B + DeepSeek-V3 via OpenRouter

# Parâmetros operacionais
PANDORA_CACHE_TTL_SEC=90             # TTL do cache Redis por fingerprint
PANDORA_TIMEOUT_SEC=2.5             # Timeout por chamada LLM (nunca travar o Hermes)
PANDORA_TEMPERATURE=0.0             # Sempre determinístico
PANDORA_MAX_TOKENS=150              # Output curto — só JSON

# Tiers de roteamento
PANDORA_TIER_LOW_THRESHOLD=3         # <= tier 3 usa fallback (economiza)
PANDORA_TIER_HIGH_THRESHOLD=7        # >= tier 7 usa ensemble (primário + validador)

# Entropy thresholds
PANDORA_ENTROPY_BLOCK=65.0           # entropy_score acima disso = chaotic → bloquear
PANDORA_ENTROPY_WARN=40.0            # entropy_score acima disso = divergent → reduzir size
```

### Atualizar `docker-compose.yml` — container hermes-orchestrator

```yaml
hermes-orchestrator:
  build: ./hermes_orchestrator
  volumes:
    - /dev/shm/hermes:/dev/shm/hermes
  environment:
    # ... variáveis existentes ...
    PANDORA_ENABLED: "${PANDORA_ENABLED:-true}"
    PANDORA_OPENAI_API_KEY: "${PANDORA_OPENAI_API_KEY}"
    PANDORA_GEMINI_API_KEY: "${PANDORA_GEMINI_API_KEY}"
    PANDORA_OPENROUTER_API_KEY: "${PANDORA_OPENROUTER_API_KEY}"
    PANDORA_CACHE_TTL_SEC: "${PANDORA_CACHE_TTL_SEC:-90}"
    PANDORA_TIMEOUT_SEC: "${PANDORA_TIMEOUT_SEC:-2.5}"
  depends_on:
    redis: {condition: service_healthy}
    timescaledb: {condition: service_healthy}
    chromadb: {condition: service_healthy}
    ml-engine: {condition: service_healthy}
```

### `hermes_orchestrator/requirements.txt` — Adicionar

```
openai>=1.40.0        # TrendWorker + Momentum fallback
google-generativeai>=0.8.0  # NewsWorker
httpx>=0.27.0         # OpenRouter (Qwen + DeepSeek) via HTTP
numpy>=1.26           # EntropyEngine (np.std)
```

---

## 14. ESTRUTURA DE ARQUIVOS NO HERMES

```
hermes_orchestrator/
├── src/
│   ├── orchestrator.py              # ATUALIZADO — usa pandora_council
│   ├── sub_agents.py                # MANTIDO — fallback quando Pandora offline
│   ├── rag_manager.py               # sem mudança
│   ├── loss_autopsy.py              # ATUALIZADO — 3 novas flags (P8, P9, P10)
│   ├── hardcoded_rules_engine.py    # ATUALIZADO — padrões Pandora
│   ├── shared_memory_writer.py      # sem mudança
│   ├── timeframe_scheduler.py       # sem mudança
│   │
│   └── pandora_council/             # ← NOVO MÓDULO COMPLETO
│       ├── __init__.py
│       ├── council.py               # PandoraCouncil — orquestrador dos 6 workers
│       ├── entropy.py               # EntropyEngine
│       ├── fusion.py                # CouncilFusionEngine (scores → tier_suggestion)
│       ├── cache.py                 # PandoraCacheManager (Redis fingerprint)
│       │
│       ├── workers/
│       │   ├── __init__.py
│       │   ├── base_worker.py       # Abstract + retry + timeout + fallback
│       │   ├── trend_worker.py      # GPT-4o — sem ml_briefing
│       │   ├── momentum_worker.py   # Qwen-72B — sem ml_briefing
│       │   ├── regime_worker.py     # Claude Sonnet — recebe regime hint
│       │   ├── reversal_worker.py   # DeepSeek-V3 — só indicadores de risco
│       │   ├── news_worker.py       # Gemini 2.0 — dados macro
│       │   └── sentiment_worker.py  # Claude Sonnet — sentimento
│       │
│       ├── providers/
│       │   ├── __init__.py
│       │   ├── base_provider.py     # Interface async comum
│       │   ├── openai_provider.py   # GPT-4o, GPT-4o-mini
│       │   ├── anthropic_provider.py # Claude Sonnet (reutiliza ANTHROPIC_API_KEY)
│       │   ├── gemini_provider.py   # Gemini 2.0
│       │   ├── openrouter_provider.py # Qwen-72B + DeepSeek-V3
│       │   └── router.py            # Roteamento por worker + tier
│       │
│       ├── validators/
│       │   ├── __init__.py
│       │   ├── json_validator.py
│       │   ├── schema_validator.py
│       │   ├── range_validator.py
│       │   └── coherence_validator.py  # Penaliza contradições internas
│       │
│       ├── prompts/                 # HARDCODED — nunca muda em runtime
│       │   ├── trend.prompt         # v1.2
│       │   ├── momentum.prompt      # v1.1
│       │   ├── regime.prompt        # v1.3
│       │   ├── reversal.prompt      # v1.1
│       │   ├── news.prompt          # v1.0
│       │   └── sentiment.prompt     # v1.2
│       │
│       └── config/
│           ├── prompt_registry.py   # Versões dos prompts por worker
│           └── worker_settings.py   # Timeouts, temperatures, retry
│
├── prompts/
│   ├── system_m15.txt               # ATUALIZADO — instrução de uso do Pandora block
│   ├── system_m30plus.txt           # ATUALIZADO — seção "Conselho Pandora"
│   ├── system_autopsy.txt           # ATUALIZADO — novas flags P8-P10
│   └── ... (demais sem mudança)
```

---

## 15. ESTRATÉGIA DE MIGRAÇÃO

### Fase 0 — Preparação (sem mudar nada no sistema atual)

```bash
# Instalar dependências novas
pip install openai google-generativeai httpx numpy

# Criar estrutura de pastas
mkdir -p hermes_orchestrator/src/pandora_council/{workers,providers,validators,prompts,config}

# Implementar pandora_council/ completo
# NÃO alterar orchestrator.py ainda
```

### Fase 1 — TimeSeal com novos campos (backward compatible)

```bash
# Adicionar campos pandora_* ao TimeSeal com defaults
# pandora_enabled=False por padrão → sistema existente não é afetado
# Adicionar colunas ao PostgreSQL (ALTER TABLE ... ADD COLUMN IF NOT EXISTS)
# Adicionar métodos to_*_worker_context() e with_pandora_council()
```

### Fase 2 — Ativar em Shadow Mode primeiro

```bash
# PANDORA_ENABLED=true no .env
# No orchestrator.py: chamar pandora.consult() mas NÃO usar na decisão
# Apenas: timeseal = timeseal.with_pandora_council(council_result)
# Salvar no banco para análise
# Monitorar latência (target: < 1000ms para não atrasar o ciclo do Hermes)
```

### Fase 3 — Ativar na decisão do Hermes

```bash
# Atualizar system_m30plus.txt com seção Pandora
# O Hermes LLM começa a receber o bloco pandora_council no contexto
# Monitorar: o Hermes está usando o tier_suggestion corretamente?
# A qualidade das decisões melhorou?
```

### Fase 4 — Ativar 16ª validação no Rust Executor

```bash
# Atualizar rust_executor/src/validation/pipeline.rs
# cargo build --release
# systemctl restart hermes-executor
# Monitorar: a validação de entropy está bloqueando os trades certos?
```

### Fase 5 — Ativar flags Pandora na Loss Autopsy

```bash
# Atualizar loss_autopsy.py
# Aguardar 50+ autopsias com novos campos
# Verificar view pandora_council_effectiveness no banco
# Verificar view pandora_hermes_alignment
```

### Rollback imediato

```bash
# PANDORA_ENABLED=false no .env
# docker compose restart hermes-orchestrator
# Sistema volta a usar sub_agents.py automaticamente (fallback no orchestrator)
# Sem downtime, sem revert de código
```

---

## 16. PROMPT PARA O AGENTE NO ANTIGRAVITY

```
Adicione o CONSELHO PANDORA ao HERMES TRADING SYSTEM existente.
O sistema Hermes já está implementado e funcional.
Esta tarefa é uma integração cirúrgica — não reescreva o que já existe.

CONTEXTO:
O Hermes tem 3 Sub-Agentes (Technical, Sentiment, Macro) que produzem texto qualitativo.
O Conselho Pandora substitui esses Sub-Agentes por 6 Workers especializados com
5 modelos LLM em roteamento dinâmico, produzindo JSON quantitativo com scores 0-100.

PRINCÍPIOS DA INTEGRAÇÃO:
1. TrendWorker e MomentumWorker NÃO recebem ml_briefing (independência preservada)
2. Sub-Agentes originais ficam como FALLBACK (quando PANDORA_ENABLED=false)
3. Entropy state "chaotic" → bloquear no orchestrator (antes do Hermes LLM)
4. Rust Executor ganha 16ª validação: pandora_entropy_state
5. Loss Autopsy ganha 3 novas flags: P8, P9, P10

ARQUIVOS A CRIAR (novos):
hermes_orchestrator/src/pandora_council/
  council.py          → PandoraCouncil (orquestrador dos 6 workers)
  entropy.py          → EntropyEngine (np.std dos scores)
  fusion.py           → CouncilFusionEngine (scores → tier_suggestion)
  cache.py            → PandoraCacheManager (Redis fingerprint)
  workers/base_worker.py       → Abstract + retry + timeout
  workers/trend_worker.py      → GPT-4o
  workers/momentum_worker.py   → Qwen-72B
  workers/regime_worker.py     → Claude Sonnet
  workers/reversal_worker.py   → DeepSeek-V3
  workers/news_worker.py       → Gemini 2.0
  workers/sentiment_worker.py  → Claude Sonnet
  providers/base_provider.py   → Interface async
  providers/openai_provider.py
  providers/anthropic_provider.py
  providers/gemini_provider.py
  providers/openrouter_provider.py  (Qwen + DeepSeek)
  providers/router.py          → get_provider(worker, tier)
  validators/coherence_validator.py
  prompts/trend.prompt         → Identidade + Proibições + Few-shot + Schema
  prompts/momentum.prompt
  prompts/regime.prompt
  prompts/reversal.prompt
  prompts/news.prompt
  prompts/sentiment.prompt
  config/prompt_registry.py    → versões dos prompts

ARQUIVOS A ATUALIZAR (modificações cirúrgicas):
ml_engine/cex_intelligence/models/timeseal.py
  → Adicionar 25 campos pandora_* com defaults (pandora_enabled=False)
  → Adicionar 7 métodos: to_*_worker_context() x6 + with_pandora_council()
  → Adicionar to_pandora_council_summary() para o prompt do Hermes

hermes_orchestrator/src/orchestrator.py
  → Importar PandoraCouncil
  → Substituir asyncio.gather(sub_agents.*) por pandora.consult()
  → Manter sub_agents como fallback em bloco else

hermes_orchestrator/src/loss_autopsy.py
  → Adicionar flags P8 (entropy alta), P9 (council vs hermes), P10 (reversal ignorado)

hermes_orchestrator/prompts/system_m30plus.txt
  → Adicionar seção "CONSELHO PANDORA — COMO INTERPRETAR" com 6 regras

rust_executor/src/validation/pipeline.rs
  → Adicionar validação 16: pandora_entropy_state check
  → Se chaotic → reject("pandora_entropy", ...)
  → Se divergent → reduzir adj_size 35%

scripts/init_db.sql
  → ALTER TABLE trades ADD COLUMN IF NOT EXISTS pandora_* (10 colunas)
  → CREATE VIEW pandora_council_effectiveness
  → CREATE VIEW pandora_hermes_alignment

.env.example
  → Adicionar seção CONSELHO PANDORA com variáveis

STACK ADICIONAL:
openai>=1.40.0        (TrendWorker)
google-generativeai>=0.8.0  (NewsWorker)
httpx>=0.27.0         (OpenRouter para Qwen + DeepSeek)
numpy>=1.26           (EntropyEngine)

REGRAS ABSOLUTAS DOS PROMPTS:
- Temperature sempre 0.0
- Max tokens 150
- Timeout 2.5s por chamada
- Output SOMENTE JSON, sem texto extra
- Cada prompt tem: Identidade + Proibições + 3 Few-shot + Schema
- Nunca sugere BUY/SELL nas workers (só scores)

ORDEM DE IMPLEMENTAÇÃO:
1. prompts/*.prompt (não dependem de nada)
2. providers/* (base + 4 implementações)
3. workers/* (base + 6 workers)
4. validators/coherence_validator.py
5. cache.py + entropy.py + fusion.py
6. council.py (orquestra tudo acima)
7. TimeSeal — novos campos e métodos
8. orchestrator.py — integra council.py
9. loss_autopsy.py — novas flags
10. system_m30plus.txt — instrução ao Hermes
11. pipeline.rs — 16ª validação
12. init_db.sql — novas colunas + views

VALIDAÇÃO FINAL:
python3 -c "from hermes_orchestrator.src.pandora_council.council import PandoraCouncil; print('Council OK')"
python3 -c "from ml_engine.cex_intelligence.models.timeseal import TimeSeal; t = TimeSeal(); print('pandora_enabled:', t.pandora_enabled)"
cd rust_executor && cargo check 2>&1 | grep "^error" | wc -l  # esperado: 0
docker exec hermes-db psql -U hermes hermesdb -c "\d trades" | grep pandora | wc -l  # esperado: 10+
```

---

*Conselho Pandora × Hermes Trading System — Blueprint de Integração v1.0*
*"6 gênios especializados consultados em paralelo antes de cada decisão do Hermes."*
*"O conselho não opera — o Hermes decide. O Executor executa. O capital é protegido."*
