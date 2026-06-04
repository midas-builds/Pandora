# PANDORA TRADING SYSTEM — BLUEPRINT COMPLETO
## Todos os Componentes — v3.0
### Documento de Codificação para Antigravity IDE

---

> Sistema Operacional Quantitativo Modular.
> Cada camada tem uma responsabilidade única, fronteiras rígidas e não improvisa.
> **"Não deixe o analista pegar o volante."**

---

## ÍNDICE

1. [Visão Geral e Princípios](#1-visão-geral-e-princípios)
2. [Mapa de Componentes e Fluxo](#2-mapa-de-componentes-e-fluxo)
3. [COMPONENTE 1 — Market Data Feed](#3-componente-1--market-data-feed)
4. [COMPONENTE 2 — ML Engine](#4-componente-2--ml-engine)
5. [COMPONENTE 3 — PANDORA (IA Box)](#5-componente-3--pandora-ia-box)
6. [COMPONENTE 4 — Fusion Engine](#6-componente-4--fusion-engine)
7. [COMPONENTE 5 — Tier Engine](#7-componente-5--tier-engine)
8. [COMPONENTE 6 — BOT EXECUTOR](#8-componente-6--bot-executor)
   - 8.1 [Recepção e Interpretação do PandoraSignal](#81-recepção-e-interpretação-do-pandorasignal)
   - 8.2 [Risk Engine](#82-risk-engine)
   - 8.3 [SL Engine — Stop Loss Dinâmico](#83-sl-engine--stop-loss-dinâmico)
   - 8.4 [TP Engine — Take Profit Adaptativo](#84-tp-engine--take-profit-adaptativo)
   - 8.5 [Trailing Engine](#85-trailing-engine)
   - 8.6 [Position Manager](#86-position-manager)
   - 8.7 [Pyramiding Engine](#87-pyramiding-engine)
   - 8.8 [Cooldown Engine](#88-cooldown-engine)
   - 8.9 [Hedge Engine](#89-hedge-engine)
   - 8.10 [Protection Engine — Hard Limits](#810-protection-engine--hard-limits)
   - 8.11 [Execution Logic — Ordem Final](#811-execution-logic--ordem-final)
9. [COMPONENTE 7 — Hermes (Auditor)](#9-componente-7--hermes-auditor)
10. [COMPONENTE 8 — Shadow Mode e Replay](#10-componente-8--shadow-mode-e-replay)
11. [Contrato de Interface entre Componentes](#11-contrato-de-interface-entre-componentes)
12. [Estrutura de Pastas do Sistema Completo](#12-estrutura-de-pastas-do-sistema-completo)
13. [Stack Tecnológica Completa](#13-stack-tecnológica-completa)
14. [Fases de Implementação](#14-fases-de-implementação)
15. [Prompts para o Agente Claude no Antigravity](#15-prompts-para-o-agente-claude-no-antigravity)

---

## 1. VISÃO GERAL E PRINCÍPIOS

### Responsabilidades Exclusivas

| Componente | Faz | Nunca Faz |
|---|---|---|
| Market Data Feed | Coleta, normaliza, distribui dados | Analisa, decide |
| ML Engine | Calcula indicadores, detecta regime, produz probabilidades | Interpreta contexto, executa |
| Pandora | Interpreta contexto com LLMs, gera scores | Calcula indicadores, executa ordens |
| Fusion Engine | Pondera scores, aplica regime weights | Decide trade, gerencia posição |
| Tier Engine | Classifica qualidade do cenário, decai tier | Opera no mercado |
| Bot Executor | Interpreta sinal, calcula risco, executa e gerencia posição | Analisa mercado, improvisa |
| Hermes | Audita, sugere calibrações offline | Opera, altera sistema em tempo real |

### Direção do Fluxo de Dados

```
Market Data → ML Engine → Pandora → Fusion → Tier → Executor → Broker
                                                         ↑
                                               Hermes (offline, feedback)
```

Dados fluem **sempre para baixo**. Nenhum componente sabe da existência dos acima dele. O Executor não conhece Pandora — ele conhece apenas o `PandoraSignal` (JSON).

---

## 2. MAPA DE COMPONENTES E FLUXO

```
┌──────────────────────────────────────────────────────────────────────┐
│  MARKET DATA FEED                                                    │
│  MT5 | Binance | NewsAPI | RSS | Fear&Greed | Funding Rate           │
│  → normaliza → distribui via Redis Pub/Sub                           │
└────────────────────────────────┬─────────────────────────────────────┘
                                 │ raw_market_data
              ┌──────────────────┴──────────────────┐
              ▼                                      ▼
┌─────────────────────────┐          ┌───────────────────────────────┐
│  ML ENGINE (Python)     │          │  PANDORA (IA Box)             │
│  XGBoost + HMM + Kalman │          │  6 Workers × 5 LLM Models     │
│  Indicadores + Regime   │          │  Prompts Hardcoded            │
│  10 sinais matemáticos  │          │  10 sinais contextuais        │
└────────────┬────────────┘          └──────────────┬────────────────┘
             │                                      │
             └─────────────────┬────────────────────┘
                               ▼
              ┌────────────────────────────────────┐
              │  FUSION ENGINE                     │
              │  Pesos Dinâmicos por Regime        │
              │  Context Modifiers                 │
              │  Entropy Score                     │
              │  Safe Mode Guard                   │
              └────────────────┬───────────────────┘
                               ▼
              ┌────────────────────────────────────┐
              │  TIER ENGINE                       │
              │  Tiers 0–9                         │
              │  Decay Automático                  │
              │  Strategy Mode                     │
              └────────────────┬───────────────────┘
                               │ PandoraSignal (JSON)
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│  BOT EXECUTOR                                                       │
│                                                                     │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────────────────────┐ │
│  │ Signal      │  │ Risk Engine  │  │ Protection Engine          │ │
│  │ Interpreter │→ │ Lot / Risco  │→ │ Hard Limits / Drawdown     │ │
│  └─────────────┘  └──────────────┘  └────────────────────────────┘ │
│                                                                     │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────────────────────┐ │
│  │ SL Engine   │  │ TP Engine    │  │ Trailing Engine            │ │
│  │ ATR/Dynamic │  │ Partial/Full │  │ Fixed/Adaptive/Momentum    │ │
│  └─────────────┘  └──────────────┘  └────────────────────────────┘ │
│                                                                     │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────────────────────┐ │
│  │ Position    │  │ Pyramiding   │  │ Cooldown Engine            │ │
│  │ Manager     │  │ Engine       │  │ Re-entry Guard             │ │
│  └─────────────┘  └──────────────┘  └────────────────────────────┘ │
│                                                                     │
│  ┌─────────────┐  ┌──────────────────────────────────────────────┐ │
│  │ Hedge Engine│  │ Execution Logic → MT5 / Binance / CCXT       │ │
│  └─────────────┘  └──────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘
                               │ trade logs
                               ▼
              ┌────────────────────────────────────┐
              │  HERMES (offline, batch)           │
              │  Auditor + Calibrador              │
              └────────────────────────────────────┘
                    ║ (paralelo, sem risco)
              ┌────────────────────────────────────┐
              │  SHADOW MODE                       │
              │  Simula sem executar               │
              └────────────────────────────────────┘
```

---

## 3. COMPONENTE 1 — MARKET DATA FEED

### Responsabilidade
Coletar, normalizar e distribuir dados brutos para ML Engine e Pandora. Não analisa. Não decide.

### Fontes de Dados

```python
# market_data/sources.py

SOURCES = {
    "price": {
        "mt5":     "MetaTrader5 API — Forex, Índices, Metais",
        "binance": "Binance WebSocket — Crypto spot/futures",
        "ccxt":    "Multi-exchange fallback",
    },
    "news": {
        "newsapi":   "NewsAPI — notícias financeiras globais",
        "finnhub":   "Finnhub — macro, earnings, FDA",
        "rss":       "Reuters, Bloomberg RSS feeds",
        "telegram":  "Canais monitorados via Telethon",
    },
    "sentiment": {
        "fear_greed":    "Alternative.me API",
        "funding_rate":  "Binance Futures funding",
        "open_interest": "Binance OI delta",
        "liquidations":  "Coinglass API",
    }
}
```

### Saída Normalizada (MarketSnapshot)

```python
# market_data/models.py

@dataclass
class MarketSnapshot:
    # Identificação
    symbol:     str          # "BTCUSDT"
    timeframe:  str          # "5m"
    timestamp:  datetime

    # Preço e estrutura
    price:               float
    high_1h:             float
    low_1h:              float
    structure:           str   # "higher_highs" | "lower_lows" | "ranging" | "choppy"

    # EMAs e slopes (calculados em Python, não pela IA)
    ema_fast:            float
    ema_slow:            float
    ema_fast_slope:      float   # slope normalizado -1 a +1
    ema_slow_slope:      float
    ema_alignment:       bool    # fast > slow

    # Momentum e volume
    rsi:                 float
    rsi_slope:           float
    macd_hist:           float
    macd_hist_slope:     float
    volume_delta:        float   # ratio volume atual / média 20 períodos
    volume_vs_avg:       float
    obv_trend:           str     # "up" | "down" | "flat"

    # Volatilidade
    atr:                 float
    atr_vs_avg:          float   # ratio ATR atual / média 14 períodos
    atr_state:           str     # "contracting" | "normal" | "expanding" | "extreme"
    bb_width:            float   # Bollinger Band width

    # Tendência
    adx:                 float
    adx_slope:           float
    plus_di:             float
    minus_di:            float

    # Liquidez e microestrutura
    spread_pips:         float
    spread_vs_avg:       float
    spread_state:        str     # "tight" | "normal" | "wide" | "very_wide"
    liquidity_state:     str     # "thin" | "normal" | "healthy" | "deep"
    vwap:                float
    distance_from_vwap:  float   # % de distância

    # Contexto de sessão
    session:             str     # "asian" | "london" | "ny" | "london_ny_overlap" | "off"
    minutes_to_close:    int
    day_of_week:         int     # 0=seg, 4=sex

    # Crypto-específico (None para Forex)
    funding_rate:        float | None
    open_interest_delta: float | None
    liquidation_level:   float | None

    # Macro / Notícias
    upcoming_news_minutes: int    # minutos até próxima notícia alto impacto (999 = nenhuma)
    upcoming_news_impact:  str    # "low" | "medium" | "high" | "none"
    macro_context:         str    # resumo em 1 linha para a IA (não para o executor)

    # Sentimento
    fear_greed_index:    int     # 0-100
    fear_greed_state:    str     # "extreme_fear" ... "extreme_greed"
```

---

## 4. COMPONENTE 2 — ML ENGINE

### Responsabilidade
Matemática pura. Calcula indicadores, detecta regimes, produz probabilidades. Não interpreta contexto, não usa LLMs.

### Tecnologias

```
Ensemble:     XGBoost + LightGBM + CatBoost + RandomForest
Regime:       HMM — hmmlearn (5 estados ocultos)
Suavização:   Kalman Filter — filterpy
Forecasting:  Prophet (tendência de médio prazo)
Features:     ta-lib (RSI, ADX, ATR, EMA, VWAP, OBV, BB)
Otimização:   Bayesian — optuna
```

### Feature Engineering

```python
# ml_engine/features.py

def build_features(snapshot: MarketSnapshot) -> dict:
    return {
        # Trend features
        "ema_cross":         1 if snapshot.ema_alignment else -1,
        "ema_spread":        (snapshot.ema_fast - snapshot.ema_slow) / snapshot.price,
        "ema_fast_slope":    snapshot.ema_fast_slope,
        "ema_slow_slope":    snapshot.ema_slow_slope,
        "adx":               snapshot.adx,
        "adx_slope":         snapshot.adx_slope,
        "di_spread":         snapshot.plus_di - snapshot.minus_di,

        # Momentum features
        "rsi":               snapshot.rsi,
        "rsi_slope":         snapshot.rsi_slope,
        "rsi_extreme":       1 if snapshot.rsi > 75 or snapshot.rsi < 25 else 0,
        "macd_hist":         snapshot.macd_hist,
        "macd_trend":        1 if snapshot.macd_hist_slope > 0 else -1,
        "obv_trend":         {"up": 1, "flat": 0, "down": -1}[snapshot.obv_trend],
        "volume_delta":      snapshot.volume_delta,

        # Volatility features
        "atr_normalized":    snapshot.atr / snapshot.price,
        "atr_ratio":         snapshot.atr_vs_avg,
        "bb_width":          snapshot.bb_width,
        "atr_expanding":     1 if snapshot.atr_state == "expanding" else 0,

        # Liquidity / structure
        "vwap_distance":     snapshot.distance_from_vwap,
        "spread_ratio":      snapshot.spread_vs_avg,
        "structure_score":   {"higher_highs": 1, "ranging": 0,
                              "lower_lows": -1, "choppy": 0}[snapshot.structure],

        # Context
        "session_quality":   {"london_ny_overlap": 1, "london": 0.7,
                              "ny": 0.7, "asian": 0.3, "off": 0}[snapshot.session],
        "news_proximity":    1 if snapshot.upcoming_news_minutes < 30 else 0,
        "fear_greed_norm":   snapshot.fear_greed_index / 100,
    }
```

### Saída Completa do ML Engine

```python
# ml_engine/models.py

@dataclass
class MLSignal:
    # Direção
    direction:            str    # "BUY" | "SELL" | "HOLD"
    direction_score:      float  # 0.0–1.0 (intensidade da direção)
    direction_confidence: float  # 0.0–1.0 (certeza do modelo)

    # Regime (HMM)
    regime:               str    # "TREND" | "RANGE" | "CHAOTIC" | "NEWS_EVENT" | "LOW_VOLUME"
    regime_confidence:    float
    hmm_state:            int    # estado oculto bruto (0–4)

    # Volatilidade
    volatility_state:     str    # "LOW" | "NORMAL" | "HIGH" | "EXTREME"
    volatility_score:     float  # 0.0–1.0
    atr_percentile:       float  # percentil do ATR nos últimos 100 períodos

    # Momentum
    momentum_score:       float  # 0.0–1.0
    momentum_confidence:  float
    momentum_direction:   str    # "accelerating" | "stable" | "decelerating"

    # Risco
    risk_score:           float  # 0.0–1.0 (maior = mais arriscado)
    exhaustion_prob:      float  # probabilidade de exaustão de movimento
    reversal_prob:        float  # probabilidade de reversão (ML puro, sem IA)

    # Avançados
    kalman_trend:         float  # tendência suavizada pelo Kalman Filter
    ensemble_agreement:   float  # concordância entre modelos do ensemble (0–1)
    feature_importance:   dict   # top 5 features que determinaram o sinal

    # Confiança geral
    confidence:           float  # score geral de confiança (0–1)
    timestamp:            datetime
```

### Regime Detection (HMM)

```python
# ml_engine/regime_detector.py

from hmmlearn import hmm
import numpy as np

class RegimeDetector:
    REGIME_MAP = {
        0: "TREND",
        1: "RANGE",
        2: "CHAOTIC",
        3: "NEWS_EVENT",
        4: "LOW_VOLUME",
    }

    def __init__(self):
        # Modelo treinado offline, carregado em memória
        self.model = self._load_pretrained()

    def detect(self, features_window: np.ndarray) -> tuple[str, float]:
        """
        features_window: array de features dos últimos N candles.
        Retorna (regime, confidence).
        """
        hidden_states = self.model.predict(features_window)
        current_state = int(hidden_states[-1])

        # Probabilidades do estado atual
        state_probs = self.model.predict_proba(features_window)
        confidence = float(state_probs[-1][current_state])

        return self.REGIME_MAP[current_state], round(confidence, 3)

    def _load_pretrained(self):
        # Carrega modelo treinado offline (joblib)
        import joblib
        return joblib.load("ml_engine/models/hmm_regime.pkl")
```

---

## 5. COMPONENTE 3 — PANDORA (IA BOX)

> Detalhamento completo disponível no `PANDORA_BLUEPRINT.md`.
> Aqui: resumo de interface e outputs para integração.

### Outputs que Pandora Entrega ao Fusion Engine

```python
# pandora/models/signals.py

@dataclass
class PandoraWorkerSignals:
    # TrendWorker
    trend_score:          int    # 0–100
    trend_direction:      str    # "bullish" | "bearish" | "neutral"
    trend_exhaustion:     int    # 0–100
    trend_confidence:     int    # 0–100

    # MomentumWorker
    momentum_score:       int
    momentum_acceleration: int
    deceleration_risk:    int
    momentum_confidence:  int

    # RegimeWorker
    market_regime:        str
    regime_confidence:    int
    stability:            int

    # ReversalWorker
    reversal_risk:        int
    fake_breakout_risk:   int
    exhaustion_probability: int
    reversal_confidence:  int

    # NewsWorker
    macro_bias:           str    # "risk_on" | "risk_off" | "neutral"
    news_impact:          int
    uncertainty:          int
    news_confidence:      int

    # SentimentWorker
    sentiment_score:      int
    sentiment_state:      str
    contrarian_signal:    int
    sentiment_confidence: int

@dataclass
class EntropyResult:
    entropy_score:        float
    entropy_state:        str   # "unanimous"|"aligned"|"mixed"|"divergent"|"chaotic"
    confidence_spread:    float
    directional_spread:   float
    tier_penalty:         int   # penalidade direta no tier
```

### Configurações Operacionais da Pandora

```python
# pandora/config/settings.py

PANDORA_CONFIG = {
    "temperature":    0.0,
    "max_tokens":     150,
    "timeout_sec":    2.5,
    "retry_max":      2,
    "retry_delay":    0.3,
    "cache_ttl_sec":  90,
}

# Quais controles o operador humano pode ajustar (os únicos):
OPERATOR_CONTROLS = {
    "active_symbols":   ["BTCUSDT", "XAUUSD"],   # ativos a analisar
    "timeframes":       ["5m", "15m"],            # timeframes ativos
    "risk_profile":     "moderate",               # conservative | moderate | aggressive
    "ia_temperature":   0.0,                      # 0.0 a 0.1
    "ia_weight":        1.0,                      # peso geral da Pandora no fusion (0.5 a 1.5)
    "min_confirmation": 60,                       # score mínimo para ir ao executor
    "tiers_enabled":    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
}
```

---

## 6. COMPONENTE 4 — FUSION ENGINE

### Responsabilidade
Recebe sinais do ML Engine + Pandora, pondera por regime, aplica modificadores contextuais, calcula Entropy Score e entrega um `market_quality_score` ao Tier Engine.

```python
# fusion/fusion_engine.py

REGIME_WEIGHTS = {
    "TREND": {
        "trend_score":        +0.22,
        "momentum_score":     +0.20,
        "regime_confidence":  +0.18,
        "ml_direction_score": +0.15,
        "stability":          +0.10,
        "reversal_risk":      -0.10,
        "news_impact":        -0.05,
        "uncertainty":        -0.05,
        "deceleration_risk":  -0.05,
    },
    "RANGE": {
        "stability":          +0.25,
        "reversal_risk":      -0.20,
        "regime_confidence":  +0.15,
        "momentum_score":     +0.12,
        "trend_score":        +0.08,
        "news_impact":        -0.10,
        "uncertainty":        -0.10,
    },
    "LOW_VOLUME": {
        "stability":          +0.30,
        "liquidity_penalty":  -0.25,
        "reversal_risk":      -0.20,
        "trend_score":        +0.10,
        "momentum_score":     +0.08,
        "news_impact":        -0.07,
    },
    "HIGH_VOLATILITY": {
        "reversal_risk":      -0.28,
        "ml_risk_score":      -0.20,
        "stability":          +0.15,
        "trend_score":        +0.15,
        "momentum_score":     +0.12,
        "news_impact":        -0.10,
    },
    "NEWS_EVENT": {
        "news_impact":        -0.38,
        "uncertainty":        -0.28,
        "trend_score":        +0.15,
        "momentum_score":     +0.12,
        "stability":          +0.07,
    },
    "CHAOTIC": {
        "_block": True,   # bloqueia todo o sistema
    },
}

CONTEXT_MODIFIERS = {
    # Bônus
    "session_london_ny":    +6,
    "session_london":       +3,
    "high_ensemble_agree":  +4,   # ensemble_agreement > 0.85

    # Penalidades de sessão
    "session_asian":        -5,
    "session_off":          -15,

    # Penalidades operacionais
    "spread_wide":          -10,
    "spread_very_wide":     -20,
    "drawdown_1pct":        -8,
    "drawdown_2pct":        -18,
    "drawdown_3pct":        -35,
    "losses_2":             -8,
    "losses_3":             -16,
    "losses_4":             -25,
    "losses_5plus":         -40,
    "news_30min":           -12,
    "news_15min":           -20,
    "news_5min":            -40,
    "low_liquidity":        -12,
    "extreme_volatility":   -15,
}

def fuse(
    ml: MLSignal,
    pandora: PandoraWorkerSignals,
    entropy: EntropyResult,
    context: dict,
    regime: str,
) -> FusionResult:

    weights = REGIME_WEIGHTS.get(regime)

    if weights.get("_block"):
        return FusionResult(
            market_quality_score=0,
            blocked=True,
            block_reason="CHAOTIC_REGIME"
        )

    # Monta dicionário unificado de scores
    scores = {
        "trend_score":        pandora.trend_score,
        "momentum_score":     pandora.momentum_score,
        "regime_confidence":  pandora.regime_confidence,
        "ml_direction_score": ml.direction_score * 100,
        "ml_risk_score":      ml.risk_score * 100,
        "stability":          pandora.stability,
        "reversal_risk":      pandora.reversal_risk,
        "news_impact":        pandora.news_impact,
        "uncertainty":        pandora.uncertainty,
        "deceleration_risk":  pandora.deceleration_risk,
        "liquidity_penalty":  0 if context["liquidity_state"] == "healthy" else 50,
    }

    # Score base ponderado por regime
    base = sum(scores.get(k, 50) * w for k, w in weights.items()
               if not k.startswith("_"))

    # Context modifiers
    ctx_mod = _apply_context_modifiers(ml, pandora, context)

    # Entropy penalty
    entropy_map = {
        "unanimous": 0, "aligned": 0,
        "mixed": -5, "divergent": -12, "chaotic": -30
    }
    entropy_pen = entropy_map.get(entropy.entropy_state, -5)

    # ML–Pandora coherence bonus/penalty
    ml_pandora_agree = _check_ml_pandora_coherence(ml, pandora)
    coherence_adj = +5 if ml_pandora_agree else -10

    final = max(0.0, min(100.0,
        base + ctx_mod + entropy_pen + coherence_adj
    ))

    return FusionResult(
        market_quality_score=round(final, 2),
        base_score=round(base, 2),
        context_modifier=ctx_mod,
        entropy_penalty=entropy_pen,
        coherence_adjustment=coherence_adj,
        fusion_regime=regime,
        blocked=False,
    )

def _check_ml_pandora_coherence(ml: MLSignal, pandora: PandoraWorkerSignals) -> bool:
    """
    Verifica se ML Engine e Pandora concordam na direção.
    ML diz BUY e Pandora diz bullish = coerentes.
    ML diz SELL e Pandora diz bullish = divergência.
    """
    ml_bull = ml.direction == "BUY"
    pandora_bull = pandora.trend_direction == "bullish"
    if ml.direction == "HOLD":
        return True  # ML incerto = não penaliza
    return ml_bull == pandora_bull
```

---

## 7. COMPONENTE 5 — TIER ENGINE

```python
# tier/tier_engine.py

SCORE_TO_TIER = [
    (20, 0), (30, 1), (40, 2), (50, 3), (60, 4),
    (70, 5), (80, 6), (88, 7), (94, 8), (101, 9),
]

def calculate_tier(score: float) -> int:
    for threshold, tier in SCORE_TO_TIER:
        if score < threshold:
            return tier
    return 9

def apply_decay(base_tier: int, context: dict, entropy: EntropyResult) -> tuple[int, int]:
    decay = 0

    # Drawdown diário
    dd = context.get("daily_drawdown_pct", 0)
    decay += {True: 4}[dd >= 2.5] if dd >= 2.5 else \
             {True: 2}[dd >= 1.5] if dd >= 1.5 else \
             {True: 1}[dd >= 1.0] if dd >= 1.0 else 0

    # Losses consecutivos
    cl = context.get("consecutive_losses", 0)
    decay += 5 if cl >= 6 else 4 if cl >= 5 else 3 if cl >= 4 else \
             2 if cl >= 3 else 1 if cl >= 2 else 0

    # Qualidade operacional
    if context.get("spread_state") == "very_wide":  decay += 3
    elif context.get("spread_state") == "wide":      decay += 1
    if context.get("session") == "off":              decay += 3
    elif context.get("session") == "asian":          decay += 1

    # Notícia iminente
    mins = context.get("upcoming_news_minutes", 999)
    decay += 5 if mins < 5 else 3 if mins < 15 else 2 if mins < 30 else 0

    # Entropy penalty
    decay += abs(entropy.tier_penalty)

    final = max(0, base_tier - decay)
    return final, decay

def select_strategy_mode(regime: str, direction: str,
                          tier: int, signals: dict) -> str:
    """
    Seleciona o modo operacional baseado em regime + direção + tier.
    """
    if tier <= 1:
        return "OBSERVATION"  # só observa, entrada mínima

    regime_modes = {
        "TREND":          "TREND_FOLLOW",
        "RANGE":          "MEAN_REVERSION",
        "HIGH_VOLATILITY": "DEFENSIVE",
        "LOW_VOLUME":     "SCALP",
        "NEWS_EVENT":     "DEFENSIVE",
    }

    base_mode = regime_modes.get(regime, "TREND_FOLLOW")

    # Override: reversão com sinal alto → MEAN_REVERSION independente
    if signals.get("reversal_risk", 0) > 70 and tier <= 4:
        return "MEAN_REVERSION"

    # Override: tier muito alto em trend → mais agressivo
    if tier >= 8 and regime == "TREND":
        return "TREND_FOLLOW_AGGRESSIVE"

    return base_mode
```

---

## 8. COMPONENTE 6 — BOT EXECUTOR

O componente mais crítico do sistema. Recebe o `PandoraSignal`, interpreta cada campo com lógica matemática rígida, e toma todas as decisões operacionais. **Não improvisa. Não interpreta texto. Opera em cima de regras e perfis.**

### 8.1 Recepção e Interpretação do PandoraSignal

O Executor é o **único componente que lê o PandoraSignal completo**. Ele não usa todos os campos da mesma forma — alguns definem a ação principal, outros modulam parâmetros, outros ativam proteções.

```python
# executor/signal_interpreter.py

class SignalInterpreter:
    """
    Traduz PandoraSignal (JSON) para ExecutionContext (Python dataclass).
    Esta é a camada de interpretação — converte scores em decisões operacionais.
    """

    def interpret(self, signal: PandoraSignal) -> ExecutionContext | None:

        # ── BLOQUEIOS IMEDIATOS ─────────────────────────────────────
        if signal.tier_after_safe == 0:
            return None   # bloqueado pelo tier engine

        if signal.fusion.get("blocked"):
            return None   # bloqueado por regime CHAOTIC

        if signal.safe_mode_active and signal.tier_after_safe > 3:
            # Safe mode limita a 3, mas double-check aqui
            return None

        # ── DIREÇÃO PRINCIPAL ───────────────────────────────────────
        # A direção vem da CONVERGÊNCIA entre ML e Pandora,
        # não de um único sinal.
        direction = self._resolve_direction(signal)
        if direction is None:
            return None   # divergência irreconciliável ML ↔ Pandora

        # ── QUALIDADE DO SINAL ──────────────────────────────────────
        signal_quality = self._assess_signal_quality(signal)

        # ── CONTEXTO DE EXECUÇÃO ────────────────────────────────────
        return ExecutionContext(
            direction=         direction,
            tier=              signal.tier_after_safe,
            strategy_mode=     signal.strategy_mode,
            signal_quality=    signal_quality,
            regime=            signal.workers["market_regime"],
            volatility_state=  signal.ml_engine["volatility_state"],
            trend_score=       signal.workers["trend_score"],
            momentum_score=    signal.workers["momentum_score"],
            reversal_risk=     signal.workers["reversal_risk"],
            exhaustion_prob=   signal.workers["exhaustion_probability"],
            news_impact=       signal.workers["news_impact"],
            entropy_state=     signal.entropy["entropy_state"],
            ensemble_agreement= signal.ml_engine["ensemble_agreement"],
            atr_state=         signal.market_data["atr_state"],
            spread_state=      signal.context["spread_state"],
            session=           signal.context["session"],
            daily_drawdown=    signal.context["daily_drawdown"],
            consecutive_losses= signal.context["consecutive_losses"],
            safe_mode=         signal.safe_mode_active,
            signal_id=         signal.signal_id,
        )

    def _resolve_direction(self, signal: PandoraSignal) -> str | None:
        """
        Direção só é confirmada se ML Engine e Pandora concordam.
        Desacordo entre eles → retorna None (sem entrada).
        """
        ml_dir  = signal.ml_engine["direction"]         # "BUY" | "SELL" | "HOLD"
        pan_dir = signal.workers["trend_direction"]      # "bullish" | "bearish" | "neutral"

        ml_to_pan = {"BUY": "bullish", "SELL": "bearish", "HOLD": "neutral"}

        if ml_dir == "HOLD":
            return None   # ML incerto → não entra

        if ml_to_pan.get(ml_dir) != pan_dir:
            # Divergência ML ↔ Pandora
            # Exceção: se tier >= 7 e ensemble_agreement > 0.88,
            # confiar no ML (caso Pandora tenha lag contextual)
            if (signal.tier_after_safe >= 7 and
                signal.ml_engine["ensemble_agreement"] > 0.88):
                return ml_dir
            return None   # divergência irreconciliável

        return ml_dir

    def _assess_signal_quality(self, signal: PandoraSignal) -> str:
        """
        Avalia qualidade holística do sinal para modular parâmetros internos.
        Usado pelos sub-engines para ajustes finos.
        """
        score = 0
        w = signal.workers

        # Indicadores positivos
        if w["trend_score"] > 75:        score += 2
        if w["momentum_score"] > 70:     score += 2
        if w["reversal_risk"] < 25:      score += 2
        if w["regime_confidence"] > 80:  score += 1
        if w["news_impact"] < 20:        score += 1
        if signal.entropy["entropy_state"] in ("unanimous", "aligned"): score += 2
        if signal.ml_engine["ensemble_agreement"] > 0.85: score += 2

        # Indicadores negativos
        if w["exhaustion_probability"] > 60: score -= 2
        if w["fake_breakout_risk"] > 50:     score -= 2
        if w["uncertainty"] > 60:            score -= 1
        if w["deceleration_risk"] > 65:      score -= 1

        if score >= 8:   return "EXCELLENT"
        elif score >= 5: return "GOOD"
        elif score >= 2: return "FAIR"
        else:            return "POOR"
```

### 8.2 Risk Engine

```python
# executor/risk_engine.py

class RiskEngine:
    """
    Calcula o tamanho de posição baseado em tier, risco da conta
    e qualidade do sinal. Hard limits invioláveis.
    """

    # Risco máximo por trade por tier (% do saldo)
    RISK_PER_TIER = {
        0: 0.00, 1: 0.10, 2: 0.20, 3: 0.30,
        4: 0.35, 5: 0.40, 6: 0.45, 7: 0.45,
        8: 0.50, 9: 0.50,
    }

    # Hard limit absoluto — nunca ultrapassa independente do tier
    HARD_LIMIT_RISK_PER_TRADE = 0.50   # 0.5% do saldo
    HARD_LIMIT_DAILY_DRAWDOWN = 3.00   # 3% do saldo
    HARD_LIMIT_WEEKLY_DRAWDOWN = 6.00  # 6% do saldo
    HARD_LIMIT_MAX_CONCURRENT  = 2.00  # 2% em risco total simultâneo

    def calculate_lot(
        self,
        ctx: ExecutionContext,
        account: AccountState,
        sl_distance_pips: float,
    ) -> float | None:

        # Hard limits verificados primeiro
        if not self._check_hard_limits(account):
            return None

        # Risco base do tier
        base_risk_pct = self.RISK_PER_TIER[ctx.tier]

        # Ajuste por qualidade do sinal
        quality_multiplier = {
            "EXCELLENT": 1.0,
            "GOOD":      0.85,
            "FAIR":      0.65,
            "POOR":      0.40,
        }[ctx.signal_quality]

        # Ajuste por volatilidade — reduz em alta volatilidade
        vol_multiplier = {
            "LOW":     1.10,
            "NORMAL":  1.00,
            "HIGH":    0.80,
            "EXTREME": 0.50,
        }[ctx.volatility_state]

        # Ajuste por reversão iminente
        reversal_multiplier = 1.0
        if ctx.reversal_risk > 60:   reversal_multiplier = 0.60
        elif ctx.reversal_risk > 45: reversal_multiplier = 0.80

        # Ajuste por drawdown — Kelly-like reduction
        drawdown_multiplier = max(0.3,
            1.0 - (ctx.daily_drawdown / self.HARD_LIMIT_DAILY_DRAWDOWN)
        )

        # Risco final ajustado
        adjusted_risk_pct = (
            base_risk_pct
            * quality_multiplier
            * vol_multiplier
            * reversal_multiplier
            * drawdown_multiplier
        )

        # Garante hard limit
        final_risk_pct = min(adjusted_risk_pct, self.HARD_LIMIT_RISK_PER_TRADE)

        # Calcula lote baseado em risco e distância do SL
        risk_amount = account.balance * (final_risk_pct / 100)
        pip_value   = account.pip_value_per_lot(ctx.symbol)
        lot_size    = risk_amount / (sl_distance_pips * pip_value)

        return round(lot_size, 2)

    def _check_hard_limits(self, account: AccountState) -> bool:
        if account.daily_drawdown_pct   >= self.HARD_LIMIT_DAILY_DRAWDOWN:  return False
        if account.weekly_drawdown_pct  >= self.HARD_LIMIT_WEEKLY_DRAWDOWN: return False
        if account.concurrent_risk_pct  >= self.HARD_LIMIT_MAX_CONCURRENT:  return False
        return True
```

### 8.3 SL Engine — Stop Loss Dinâmico

```python
# executor/sl_engine.py

class SLEngine:
    """
    Calcula Stop Loss baseado no modo do tier e nas condições atuais.
    SL nunca é calculado pela IA — sempre por fórmulas matemáticas.
    """

    SL_MODES = {
        "fixed_tight":       {"atr_mult": 1.0, "min_pips": 8,   "max_pips": 15},
        "fixed_normal":      {"atr_mult": 1.3, "min_pips": 12,  "max_pips": 25},
        "atr_tight":         {"atr_mult": 1.5, "min_pips": 15,  "max_pips": 35},
        "atr_normal":        {"atr_mult": 2.0, "min_pips": 20,  "max_pips": 50},
        "atr_dynamic":       {"atr_mult": 2.5, "min_pips": 25,  "max_pips": 70},
        "adaptive_wide":     {"atr_mult": 3.0, "min_pips": 35,  "max_pips": 100},
        "dynamic_adaptive":  {"atr_mult": 3.5, "min_pips": 40,  "max_pips": 150},
    }

    def calculate(
        self,
        ctx: ExecutionContext,
        snapshot: MarketSnapshot,
        tier_profile: dict,
    ) -> float:
        """
        Retorna a distância do SL em pips.
        """
        mode_cfg = self.SL_MODES[tier_profile["sl_mode"]]
        atr_pips = snapshot.atr / snapshot.pip_size

        # SL base = ATR × multiplicador
        sl_pips = atr_pips * mode_cfg["atr_mult"]

        # Ajuste por volatilidade extrema
        if ctx.volatility_state == "EXTREME":
            sl_pips *= 1.4

        # Ajuste por reversão iminente — SL mais apertado (sai mais rápido)
        if ctx.reversal_risk > 65:
            sl_pips *= 0.80

        # Ajuste por regime RANGE — SL mais curto (stop abaixo/acima do range)
        if ctx.regime == "RANGE":
            sl_pips *= 0.75

        # Garante min/max do modo
        sl_pips = max(mode_cfg["min_pips"],
                      min(sl_pips, mode_cfg["max_pips"]))

        # Ajuste estrutural — SL nunca dentro de spread
        sl_pips = max(sl_pips, snapshot.spread_pips * 2.5)

        return round(sl_pips, 1)
```

### 8.4 TP Engine — Take Profit Adaptativo

```python
# executor/tp_engine.py

class TPEngine:
    """
    Calcula alvos de Take Profit parciais e finais.
    Adapta risk:reward baseado em tier e qualidade do sinal.
    """

    TP_PROFILES = {
        "conservative_fixed":   {"rr": 1.5,  "partials": [1.0],        "runner": False},
        "conservative":         {"rr": 1.8,  "partials": [1.0, 1.5],   "runner": False},
        "partial_conservative": {"rr": 2.0,  "partials": [1.2, 1.8],   "runner": False},
        "partial_balanced":     {"rr": 2.5,  "partials": [1.5, 2.0],   "runner": True,  "runner_rr": 3.5},
        "partial_runner":       {"rr": 3.0,  "partials": [1.5, 2.5],   "runner": True,  "runner_rr": 5.0},
        "runner_expansive":     {"rr": 3.5,  "partials": [2.0, 3.0],   "runner": True,  "runner_rr": 7.0},
        "full_runner":          {"rr": 4.0,  "partials": [2.0, 3.5],   "runner": True,  "runner_rr": 9.0},
        "max_runner":           {"rr": 5.0,  "partials": [2.5, 4.0],   "runner": True,  "runner_rr": 12.0},
    }

    def calculate(
        self,
        ctx: ExecutionContext,
        sl_pips: float,
        tier_profile: dict,
    ) -> TPPlan:
        """
        Retorna um plano completo de TPs (parciais + runner).
        """
        profile = self.TP_PROFILES[tier_profile["tp_mode"]]
        base_rr = profile["rr"]

        # Ajuste por qualidade — sinal excelente pode expandir RR
        if ctx.signal_quality == "EXCELLENT" and ctx.tier >= 6:
            base_rr *= 1.20
        elif ctx.signal_quality == "POOR":
            base_rr *= 0.75

        # Ajuste por momentum — momentum forte = deixa correr mais
        if ctx.momentum_score > 80:
            base_rr *= 1.10

        # Ajuste por exaustão — exaustão alta = realiza antes
        if ctx.exhaustion_prob > 55:
            base_rr *= 0.80

        # Calcula TPs parciais em pips
        tp_levels = []
        for rr in profile["partials"]:
            adjusted_rr = rr * (base_rr / profile["rr"])
            tp_levels.append(round(sl_pips * adjusted_rr, 1))

        # Runner (posição residual que vai com trailing)
        runner_tp = None
        if profile["runner"]:
            runner_rr = profile["runner_rr"]
            if ctx.signal_quality == "EXCELLENT":
                runner_rr *= 1.30
            runner_tp = round(sl_pips * runner_rr, 1)

        # Volumes de realização parcial
        partial_pcts = self._calc_partial_pcts(tier_profile, len(tp_levels))

        return TPPlan(
            tp_levels=tp_levels,
            partial_pcts=partial_pcts,
            runner_tp=runner_tp,
            has_runner=profile["runner"],
        )

    def _calc_partial_pcts(self, tier_profile: dict, n_partials: int) -> list[float]:
        """
        Define quanto % realizar em cada TP parcial.
        O restante fica como runner.
        """
        tier = tier_profile.get("tier", 4)
        if n_partials == 1:
            return [0.60]    # realiza 60%, 40% runner
        if n_partials == 2:
            if tier >= 7:
                return [0.30, 0.30]   # 30% + 30% = 60% realizado, 40% runner
            return [0.40, 0.35]       # 40% + 35% = 75% realizado, 25% runner
        return [0.30, 0.25, 0.25]
```

### 8.5 Trailing Engine

```python
# executor/trailing_engine.py

class TrailingEngine:
    """
    Gerencia o trailing stop durante a posição aberta.
    Atualiza continuamente baseado em sinais novos da Pandora.
    """

    TRAILING_MODES = {
        "fixed":           {"type": "pips",       "distance_atr_mult": 1.5},
        "adaptive":        {"type": "atr",        "distance_atr_mult": 2.0},
        "intelligent":     {"type": "structure",  "distance_atr_mult": 2.5},
        "momentum_based":  {"type": "momentum",   "distance_atr_mult": 3.0},
    }

    def update(
        self,
        position: OpenPosition,
        new_signal: PandoraSignal,
        snapshot: MarketSnapshot,
        tier_profile: dict,
    ) -> float | None:
        """
        Retorna novo SL (trailing) ou None se não deve mover.
        """
        if not tier_profile.get("trailing"):
            return None

        mode = tier_profile["trailing_mode"]
        atr_pips = snapshot.atr / snapshot.pip_size
        w = new_signal.workers

        if mode == "fixed":
            return self._fixed_trailing(position, snapshot, atr_pips, tier_profile)

        elif mode == "adaptive":
            # ATR trailing — acompanha volatilidade
            distance = atr_pips * 2.0
            # Aperta se reversão aumentou
            if w["reversal_risk"] > 55:
                distance *= 0.70
            return self._calc_new_sl(position, snapshot.price, distance, position.direction)

        elif mode == "intelligent":
            # Trailing baseado em estrutura de mercado (suporte/resistência)
            # Usa níveis de EMA e VWAP como referência
            return self._structure_trailing(position, snapshot, atr_pips, w)

        elif mode == "momentum_based":
            # Trailing solto quando momentum forte, apertado quando cai
            momentum = w["momentum_score"]
            if momentum > 75:
                distance = atr_pips * 3.5   # deixa mais espaço
            elif momentum > 55:
                distance = atr_pips * 2.5
            else:
                distance = atr_pips * 1.5   # aperta se momentum cai
            # Aperta ainda mais em exaustão
            if w["exhaustion_probability"] > 65:
                distance *= 0.65
            return self._calc_new_sl(position, snapshot.price, distance, position.direction)

        return None

    def _structure_trailing(self, position, snapshot, atr_pips, workers):
        """
        Trailing respeita estrutura: SL abaixo da EMA lenta em BUY,
        acima em SELL. Evita stops em pontos "matemáticos" óbvios.
        """
        if position.direction == "BUY":
            # SL estrutural = EMA lenta - buffer ATR
            structural_sl = snapshot.ema_slow - (atr_pips * snapshot.pip_size * 1.2)
            # Nunca recua (trailing só avança)
            return max(position.current_sl, structural_sl)
        else:
            structural_sl = snapshot.ema_slow + (atr_pips * snapshot.pip_size * 1.2)
            return min(position.current_sl, structural_sl)

    def _calc_new_sl(self, position, price, distance_pips, direction):
        pip = position.pip_size
        if direction == "BUY":
            new_sl = price - distance_pips * pip
            return max(position.current_sl, new_sl)   # só avança
        else:
            new_sl = price + distance_pips * pip
            return min(position.current_sl, new_sl)   # só avança
```

### 8.6 Position Manager

```python
# executor/position_manager.py

class PositionManager:
    """
    Gerencia o ciclo de vida das posições abertas.
    Decide: manter, reforçar, escalar, fechar parcial, fechar total.
    """

    def evaluate_open_positions(
        self,
        positions: list[OpenPosition],
        new_signal: PandoraSignal,
        snapshot: MarketSnapshot,
        account: AccountState,
    ) -> list[PositionAction]:
        actions = []

        for pos in positions:
            action = self._evaluate_single(pos, new_signal, snapshot, account)
            actions.append(action)

        return actions

    def _evaluate_single(
        self,
        pos: OpenPosition,
        signal: PandoraSignal,
        snapshot: MarketSnapshot,
        account: AccountState,
    ) -> PositionAction:
        w = signal.workers

        # ── FECHAR TOTAL — condições de saída forçada ────────────────
        # Exaustão extrema detectada
        if w["exhaustion_probability"] > 78 and pos.unrealized_pnl_pct > 0.3:
            return PositionAction(pos.id, "CLOSE_FULL", reason="EXHAUSTION_EXTREME")

        # Reversão iminente com lucro disponível
        if (w["reversal_risk"] > 72 and
            w["fake_breakout_risk"] > 65 and
            pos.unrealized_pnl_pct > 0.2):
            return PositionAction(pos.id, "CLOSE_FULL", reason="REVERSAL_RISK_HIGH")

        # Direção virou (ML + Pandora concordam na inversão)
        if self._direction_reversed(pos, signal):
            return PositionAction(pos.id, "CLOSE_FULL", reason="DIRECTION_REVERSED")

        # Regime mudou para CHAOTIC
        if w["market_regime"] == "CHAOTIC":
            return PositionAction(pos.id, "CLOSE_FULL", reason="REGIME_CHAOTIC")

        # Hard limit de drawdown atingido
        if account.daily_drawdown_pct >= 3.0:
            return PositionAction(pos.id, "CLOSE_FULL", reason="DAILY_DRAWDOWN_LIMIT")

        # ── FECHAR PARCIAL ────────────────────────────────────────────
        # Exaustão moderada com lucro — realiza parte
        if (w["exhaustion_probability"] > 55 and
            pos.unrealized_pnl_pct > 0.5 and
            not pos.partial_closed):
            return PositionAction(pos.id, "CLOSE_PARTIAL",
                                  close_pct=0.50, reason="EXHAUSTION_PARTIAL")

        # ── MOVER SL PARA BREAKEVEN ───────────────────────────────────
        if (pos.unrealized_pnl_pips >= pos.sl_distance_pips * 1.2 and
            not pos.sl_at_breakeven):
            return PositionAction(pos.id, "MOVE_SL_BREAKEVEN",
                                  reason="PROFIT_COVERS_SL")

        # ── MANTER ────────────────────────────────────────────────────
        return PositionAction(pos.id, "HOLD", reason="CONDITIONS_OK")

    def _direction_reversed(self, pos: OpenPosition,
                             signal: PandoraSignal) -> bool:
        w = signal.workers
        ml = signal.ml_engine

        if pos.direction == "BUY":
            pandora_bearish = w["trend_direction"] == "bearish"
            ml_sell = ml["direction"] == "SELL"
            return pandora_bearish and ml_sell  # ambos concordam na inversão
        else:
            pandora_bullish = w["trend_direction"] == "bullish"
            ml_buy = ml["direction"] == "BUY"
            return pandora_bullish and ml_buy
```

### 8.7 Pyramiding Engine

```python
# executor/pyramiding_engine.py

class PyramidingEngine:
    """
    Gerencia entradas adicionais em posições abertas quando o mercado
    confirma a direção com scores crescentes.
    """

    def should_pyramid(
        self,
        pos: OpenPosition,
        new_signal: PandoraSignal,
        tier_profile: dict,
        account: AccountState,
    ) -> PyramidDecision:
        w = new_signal.workers

        # Pyramiding só permitido a partir de tier 6
        if not tier_profile.get("pyramiding"):
            return PyramidDecision(allowed=False, reason="TIER_TOO_LOW")

        # Já atingiu o máximo de entradas
        if pos.pyramid_count >= tier_profile["pyramiding_max"]:
            return PyramidDecision(allowed=False, reason="MAX_PYRAMID_REACHED")

        # Posição precisa estar em lucro antes de escalar
        if pos.unrealized_pnl_pips < pos.sl_distance_pips * 0.8:
            return PyramidDecision(allowed=False, reason="POSITION_NOT_IN_PROFIT")

        # Momentum precisa estar acelerando (não desacelerando)
        if w["deceleration_risk"] > 45:
            return PyramidDecision(allowed=False, reason="MOMENTUM_DECELERATING")

        # Reversão iminente bloqueia pyramiding
        if w["reversal_risk"] > 40:
            return PyramidDecision(allowed=False, reason="REVERSAL_RISK_TOO_HIGH")

        # Exaustão bloqueia pyramiding
        if w["exhaustion_probability"] > 50:
            return PyramidDecision(allowed=False, reason="EXHAUSTION_DETECTED")

        # Score tem que ser igual ou maior que a entrada original
        current_score = new_signal.fusion["market_quality_score"]
        if current_score < pos.entry_score * 0.90:
            return PyramidDecision(allowed=False, reason="SCORE_DEGRADED")

        # Hard limit de risco concurrent
        if account.concurrent_risk_pct >= 1.80:
            return PyramidDecision(allowed=False, reason="CONCURRENT_RISK_LIMIT")

        # Pyramiding: lote reduzido (50% do original) e SL ajustado
        pyramid_lot = round(pos.original_lot * 0.50, 2)

        return PyramidDecision(
            allowed=True,
            lot=pyramid_lot,
            reason="CONDITIONS_CONFIRMED",
            pyramid_number=pos.pyramid_count + 1,
        )
```

### 8.8 Cooldown Engine

```python
# executor/cooldown_engine.py

class CooldownEngine:
    """
    Impede entradas em sequência rápida.
    Cooldown varia por tier, resultado do trade anterior e contexto.
    """

    def is_in_cooldown(
        self,
        symbol: str,
        tier: int,
        tier_profile: dict,
        last_trade: TradeRecord | None,
        context: dict,
    ) -> CooldownStatus:

        if last_trade is None:
            return CooldownStatus(active=False)

        base_cooldown = tier_profile["cooldown_sec"]

        # Extensão após loss — dobra o cooldown
        if last_trade.result == "LOSS":
            base_cooldown *= 2.0

        # Extensão após loss grande (> 0.4% do saldo)
        if last_trade.result == "LOSS" and last_trade.pnl_pct < -0.4:
            base_cooldown *= 3.0

        # Redução após win com score excelente — permite reentrada mais rápida
        if (last_trade.result == "WIN" and
            last_trade.signal_quality == "EXCELLENT" and
            tier >= 7):
            base_cooldown *= 0.50

        # Extensão por drawdown
        if context["daily_drawdown"] > 1.5:
            base_cooldown *= 1.5

        elapsed = (datetime.now() - last_trade.exit_time).total_seconds()

        return CooldownStatus(
            active=elapsed < base_cooldown,
            remaining_sec=max(0, base_cooldown - elapsed),
            reason=f"base={tier_profile['cooldown_sec']}s adjusted={base_cooldown:.0f}s",
        )
```

### 8.9 Hedge Engine

```python
# executor/hedge_engine.py

class HedgeEngine:
    """
    Abre posição oposta como proteção em situações específicas.
    Hedge é uma ferramenta defensiva, nunca especulativa.
    Disponível apenas em tiers 1–3 (perfis conservadores).
    """

    def should_hedge(
        self,
        pos: OpenPosition,
        new_signal: PandoraSignal,
        tier_profile: dict,
    ) -> HedgeDecision:

        # Hedge só disponível em tiers conservadores
        if not tier_profile.get("hedge_allowed"):
            return HedgeDecision(allowed=False)

        w = new_signal.workers

        # Condições para hedge defensivo
        conditions = [
            w["reversal_risk"] > 70,              # reversão iminente
            w["news_impact"] > 80,                # notícia de alto impacto
            pos.unrealized_pnl_pct < -0.25,       # posição em perda
            w["market_regime"] in ("NEWS_EVENT", "CHAOTIC"),
        ]

        active_conditions = sum(conditions)

        if active_conditions >= 2:
            # Hedge com 50% do lote da posição original
            hedge_lot = round(pos.lot * 0.50, 2)
            hedge_dir = "SELL" if pos.direction == "BUY" else "BUY"

            return HedgeDecision(
                allowed=True,
                direction=hedge_dir,
                lot=hedge_lot,
                reason=f"{active_conditions} hedge conditions active",
            )

        return HedgeDecision(allowed=False)
```

### 8.10 Protection Engine — Hard Limits

```python
# executor/protection_engine.py

class ProtectionEngine:
    """
    Última linha de defesa. Verifica hard limits ANTES de qualquer execução.
    Inviolável — nenhum tier, sinal ou configuração bypassa este módulo.
    """

    HARD_LIMITS = {
        "max_daily_drawdown_pct":    3.0,
        "max_weekly_drawdown_pct":   6.0,
        "max_monthly_drawdown_pct": 12.0,
        "max_concurrent_risk_pct":   2.0,
        "max_positions_total":       8,
        "max_positions_per_symbol":  3,
        "max_lot_single_trade":      5.0,
        "max_risk_per_trade_pct":    0.50,
        "min_balance_to_operate":    500.0,  # USD
    }

    def check_all(
        self,
        account: AccountState,
        pending_order: PendingOrder | None = None,
    ) -> ProtectionResult:
        violations = []

        if account.daily_drawdown_pct >= self.HARD_LIMITS["max_daily_drawdown_pct"]:
            violations.append("DAILY_DRAWDOWN_LIMIT")

        if account.weekly_drawdown_pct >= self.HARD_LIMITS["max_weekly_drawdown_pct"]:
            violations.append("WEEKLY_DRAWDOWN_LIMIT")

        if account.concurrent_risk_pct >= self.HARD_LIMITS["max_concurrent_risk_pct"]:
            violations.append("CONCURRENT_RISK_LIMIT")

        if len(account.open_positions) >= self.HARD_LIMITS["max_positions_total"]:
            violations.append("MAX_POSITIONS_TOTAL")

        if account.balance < self.HARD_LIMITS["min_balance_to_operate"]:
            violations.append("MINIMUM_BALANCE")

        if pending_order:
            if pending_order.lot > self.HARD_LIMITS["max_lot_single_trade"]:
                violations.append("LOT_SIZE_EXCEEDS_LIMIT")
            if pending_order.risk_pct > self.HARD_LIMITS["max_risk_per_trade_pct"]:
                violations.append("RISK_PER_TRADE_EXCEEDS_LIMIT")

        return ProtectionResult(
            approved=len(violations) == 0,
            violations=violations,
        )
```

### 8.11 Execution Logic — Ordem Final

```python
# executor/execution_engine.py

class ExecutionEngine:
    """
    Orquestra todos os sub-engines e produz a ordem final.
    Este é o ponto de entrada do Executor para uma nova análise.
    """

    def run(self, signal: PandoraSignal, snapshot: MarketSnapshot) -> ExecutionReport:

        report = ExecutionReport(signal_id=signal.signal_id)

        # 1. Protection Engine — hard limits (primeiro sempre)
        protection = self.protection.check_all(self.account)
        if not protection.approved:
            return report.blocked(protection.violations)

        # 2. Cooldown check
        cooldown = self.cooldown.is_in_cooldown(
            signal.symbol, signal.tier_after_safe,
            self.tier_profiles[signal.tier_after_safe],
            self.db.get_last_trade(signal.symbol),
            signal.context,
        )
        if cooldown.active:
            return report.blocked([f"COOLDOWN_{cooldown.remaining_sec:.0f}s"])

        # 3. Signal Interpreter — resolve direção e qualidade
        ctx = self.interpreter.interpret(signal)
        if ctx is None:
            return report.no_action("SIGNAL_INVALID_OR_DIVERGENT")

        # 4. Avalia posições abertas
        open_positions = self.db.get_open_positions(signal.symbol)
        if open_positions:
            position_actions = self.position_manager.evaluate_open_positions(
                open_positions, signal, snapshot, self.account
            )
            self._execute_position_actions(position_actions)

            # Verifica pyramiding nas posições existentes
            for pos in open_positions:
                pyramid_decision = self.pyramiding.should_pyramid(
                    pos, signal,
                    self.tier_profiles[signal.tier_after_safe],
                    self.account,
                )
                if pyramid_decision.allowed:
                    self._execute_pyramid(pos, pyramid_decision, signal)

        # 5. Nova entrada (se não há posição na mesma direção)
        direction_positions = [p for p in open_positions
                               if p.direction == ctx.direction]
        max_per_symbol = self.HARD_LIMITS["max_positions_per_symbol"]

        if len(direction_positions) < max_per_symbol:

            # SL
            sl_pips = self.sl_engine.calculate(
                ctx, snapshot, self.tier_profiles[signal.tier_after_safe]
            )

            # Risk / Lot
            lot = self.risk_engine.calculate_lot(ctx, self.account, sl_pips)
            if lot is None or lot <= 0:
                return report.no_action("LOT_CALCULATION_FAILED")

            # TP Plan
            tp_plan = self.tp_engine.calculate(
                ctx, sl_pips, self.tier_profiles[signal.tier_after_safe]
            )

            # Protection check com a ordem pendente
            pending = PendingOrder(lot=lot, risk_pct=signal.context.get("risk_pct", 0))
            protection2 = self.protection.check_all(self.account, pending)
            if not protection2.approved:
                return report.blocked(protection2.violations)

            # Hedge check (só em tiers conservadores)
            hedge = self.hedge.should_hedge(
                None, signal, self.tier_profiles[signal.tier_after_safe]
            )

            # Executa no broker
            order = self._send_order(
                direction=ctx.direction,
                symbol=signal.symbol,
                lot=lot,
                sl_pips=sl_pips,
                tp_plan=tp_plan,
                tier=signal.tier_after_safe,
                signal_id=signal.signal_id,
            )

            # Salva log completo
            self.db.save_trade_log(order, signal, ctx, sl_pips, tp_plan)
            report.set_order(order)

        return report
```

### Estrutura de Pastas do Executor

```
executor/
├── core.py                  # ExecutionEngine — orquestrador principal
├── signal_interpreter.py    # Interpreta PandoraSignal → ExecutionContext
├── risk_engine.py           # Calcula lote e risco
├── sl_engine.py             # Stop Loss dinâmico
├── tp_engine.py             # Take Profit adaptativo
├── trailing_engine.py       # Trailing stop por modo
├── position_manager.py      # Gerencia posições abertas
├── pyramiding_engine.py     # Entradas adicionais
├── cooldown_engine.py       # Controle de frequência
├── hedge_engine.py          # Proteção por hedge
├── protection_engine.py     # Hard limits — inviolável
├── execution_engine.py      # Ordem final para o broker
├── brokers/
│   ├── base_broker.py       # Interface comum
│   ├── mt5_broker.py        # MetaTrader 5
│   ├── binance_broker.py    # Binance Futures
│   └── ccxt_broker.py       # Multi-exchange
├── models/
│   ├── execution_context.py
│   ├── open_position.py
│   ├── pending_order.py
│   └── trade_record.py
└── config/
    ├── tiers.yaml
    ├── hard_limits.yaml
    └── strategy_modes.yaml
```

---

## 9. COMPONENTE 7 — HERMES (AUDITOR)

```python
# hermes/analyzer.py

HERMES_SYSTEM_PROMPT = """
Você é HERMES v1.0, auditor quantitativo offline de sistemas de trading.

FUNÇÃO: Analisar logs de performance e identificar padrões de falha sistêmica.

VOCÊ NUNCA:
- Altera parâmetros em tempo real
- Envia ordens ao mercado
- Toma decisões operacionais

VOCÊ ANALISA:
- Correlação entre scores de workers e resultado do trade
- Workers com performance degradada por regime
- Padrões de tier decay desnecessário ou insuficiente
- Entropy score vs resultado (alta entropy = losses? confirma?)
- Drift de modelos LLM (via drift_detector logs)
- Eficácia do Safe Mode (bloqueou trades ruins? bloqueou trades bons?)
- Prompts que geraram outputs incoerentes frequentemente
- Horários e sessões com pior performance por tier

RESPONDA APENAS EM JSON:
{
  "session_quality": "excellent|good|poor|critical",
  "worker_performance": {
    "trend": {"accuracy": 0.0, "issue": "...", "severity": "low|medium|high"},
    "momentum": {...}
  },
  "weight_suggestions": {
    "trend_weight": {"current": 0.22, "suggested": 0.18, "reason": "..."}
  },
  "tier_calibration": {
    "issue": "...",
    "suggestion": "..."
  },
  "safe_mode_effectiveness": {
    "blocks_that_were_correct": 0,
    "blocks_that_missed_wins": 0,
    "verdict": "..."
  },
  "entropy_correlation": "...",
  "model_drift_alerts": [...],
  "prompt_suggestions": [...],
  "priority": "low|medium|high|critical",
  "next_session": "..."
}
"""
```

---

## 10. COMPONENTE 8 — SHADOW MODE E REPLAY

### Shadow Mode

```python
# shadow/shadow_executor.py
# Roda em paralelo com o executor real.
# Recebe o mesmo PandoraSignal e simula o resultado
# com parâmetros experimentais (novos pesos, novos prompts).
# Salva comparação no banco sem executar no broker.

SHADOW_CONFIG = {
    "enabled": True,
    "test_weights": {
        "trend_weight":    0.20,
        "momentum_weight": 0.24,
    },
    "test_prompts": {
        "trend": "trend_v1.3_test",
    },
    "test_tier_decay": {
        "losses_2_penalty": 2,   # testando penalidade maior
    }
}
```

### Replay Engine

```python
# replay/replay_engine.py
# Reproduz sessão histórica tick-by-tick.
# Permite calibrar pesos do Fusion Engine com dados reais.
# Hermes usa Replay para validar sugestões antes de aplicar.

def replay_session(session_date: str, new_params: dict | None = None) -> ReplayReport:
    signals = db.load_session_signals(session_date)
    trades  = db.load_session_trades(session_date)
    results = []

    for signal in signals:
        if new_params:
            signal = apply_test_params(signal, new_params)

        # Recalcula com parâmetros atuais ou de teste
        new_fusion = fusion_engine.fuse(...)
        new_tier, decay = tier_engine.calculate(...)

        trade = find_matching_trade(signal.signal_id, trades)
        results.append({
            "original_tier":  signal.tier_after_decay,
            "replayed_tier":  new_tier,
            "trade_result":   trade.result if trade else "NO_TRADE",
            "pnl":            trade.pnl_pct if trade else 0.0,
        })

    return ReplayReport(date=session_date, comparisons=results)
```

---

## 11. CONTRATO DE INTERFACE ENTRE COMPONENTES

### Interfaces de dados entre cada componente

```
MarketDataFeed → ML Engine:    MarketSnapshot (dataclass)
MarketDataFeed → Pandora:      MarketSnapshot (dataclass)
ML Engine → Fusion:            MLSignal (dataclass)
Pandora → Fusion:              PandoraWorkerSignals + EntropyResult (dataclass)
Fusion → Tier:                 FusionResult (dataclass)
Tier → Executor:               PandoraSignal (JSON via FastAPI)
Executor → Broker:             Order (MT5/Binance API calls)
Executor → Hermes:             TradeLog (PostgreSQL)
Executor → Shadow:             PandoraSignal (shared in-process)
Hermes → Human:                HermesReport (JSON/PDF)
Human → System:                config YAML updates (offline)
```

### Versionamento do PandoraSignal

```python
# Toda mudança no schema do PandoraSignal é uma breaking change.
# O Executor verifica a versão antes de processar.

SUPPORTED_SIGNAL_VERSIONS = ["2.0", "2.1"]

def validate_signal_version(signal: dict) -> bool:
    version = signal.get("pandora_version", "unknown")
    if version not in SUPPORTED_SIGNAL_VERSIONS:
        raise UnsupportedSignalVersion(f"Version {version} not supported.")
    return True
```

---

## 12. ESTRUTURA DE PASTAS DO SISTEMA COMPLETO

```
trading_system/
│
├── market_data/
│   ├── collectors/
│   │   ├── mt5_collector.py
│   │   ├── binance_collector.py
│   │   ├── news_collector.py
│   │   └── sentiment_collector.py
│   ├── normalizer.py
│   ├── publisher.py          # Redis Pub/Sub
│   └── models.py             # MarketSnapshot
│
├── ml_engine/
│   ├── features.py
│   ├── ensemble.py           # XGBoost + LightGBM + CatBoost
│   ├── regime_detector.py    # HMM
│   ├── kalman_filter.py
│   ├── signal_builder.py     # Monta MLSignal
│   └── models/               # Modelos treinados (joblib)
│
├── pandora/                  # Ver PANDORA_BLUEPRINT.md completo
│   ├── core/
│   ├── prompts/
│   ├── workers/
│   ├── providers/
│   ├── validators/
│   ├── normalizers/
│   ├── models/
│   ├── config/
│   └── api/
│
├── fusion/
│   ├── fusion_engine.py
│   ├── entropy_engine.py
│   ├── safe_mode.py
│   └── models.py             # FusionResult
│
├── tier/
│   ├── tier_engine.py
│   ├── strategy_selector.py
│   └── config/
│       ├── tiers.yaml
│       └── strategy_modes.yaml
│
├── executor/                 # Detalhado na seção 8
│   ├── core.py
│   ├── signal_interpreter.py
│   ├── risk_engine.py
│   ├── sl_engine.py
│   ├── tp_engine.py
│   ├── trailing_engine.py
│   ├── position_manager.py
│   ├── pyramiding_engine.py
│   ├── cooldown_engine.py
│   ├── hedge_engine.py
│   ├── protection_engine.py
│   ├── execution_engine.py
│   ├── brokers/
│   ├── models/
│   └── config/
│
├── hermes/
│   ├── analyzer.py
│   ├── llm_analyst.py
│   ├── report_generator.py
│   └── calibration_suggester.py
│
├── shadow/
│   ├── shadow_executor.py
│   └── shadow_database.py
│
├── replay/
│   ├── replay_engine.py
│   └── replay_report.py
│
├── shared/
│   ├── database.py           # PostgreSQL async
│   ├── redis_client.py
│   ├── logger.py             # structlog JSON
│   ├── metrics.py            # Prometheus
│   └── models/
│       ├── pandora_signal.py # PandoraSignal — contrato central
│       ├── account_state.py
│       └── trade_record.py
│
├── config/
│   ├── system.yaml           # Config global
│   ├── operator_controls.yaml # Únicos controles do operador
│   └── .env                  # API keys (nunca commitar)
│
└── tests/
    ├── unit/
    ├── integration/
    └── fixtures/
```

---

## 13. STACK TECNOLÓGICA COMPLETA

```yaml
# Linguagem e Runtime
python:           "3.12"
asyncio:          "native"

# API e Comunicação
fastapi:          "0.115"        # API da Pandora
pydantic:         "v2"           # Validação e schemas
redis:            "7.x"          # Cache + Pub/Sub
rabbitmq:         "3.x"          # Opcional: fila de sinais

# Banco de Dados
postgresql:       "16"
sqlalchemy:       "2.0 async"
alembic:          "latest"       # Migrations

# LLM APIs (Pandora)
openai:           "gpt-4o, gpt-4o-mini"
anthropic:        "claude-sonnet"
google-generativeai: "gemini-2.0-flash"
openrouter:       "qwen-72b, deepseek-v3"

# ML Engine
xgboost:          ">=2.0"
lightgbm:         ">=4.0"
catboost:         ">=1.2"
scikit-learn:     ">=1.4"
hmmlearn:         ">=0.3"
filterpy:         ">=1.4"
optuna:           ">=3.0"
ta-lib:           ">=0.4"
numpy:            ">=1.26"
pandas:           ">=2.0"
scipy:            ">=1.12"

# Market Data
MetaTrader5:      ">=5.0"
ccxt:             ">=4.0"
binance:          "python-binance"
newsapi-python:   ">=0.2"
feedparser:       ">=6.0"

# Observability
structlog:        ">=23.0"
prometheus-client: ">=0.19"
grafana:          "latest"

# Dev / Test
pytest:           ">=7.0"
pytest-asyncio:   ">=0.23"
pytest-cov:       ">=4.0"
docker:           ">=24"
python-dotenv:    ">=1.0"
joblib:           ">=1.3"        # Serialização modelos ML
```

---

## 14. FASES DE IMPLEMENTAÇÃO

### FASE 1 — Base Funcional (Semanas 1–6)

```
✅ MarketDataFeed básico (MT5 ou Binance)
✅ ML Engine com 3 modelos (XGBoost + LightGBM + HMM regime)
✅ Pandora: 3 workers (Trend, Momentum, Regime)
✅ Pandora: 2 modelos (GPT + Qwen fallback)
✅ Validation layer básica (JSON + Schema + Range)
✅ Fusion Engine com pesos fixos
✅ Tier Engine: Tiers 0–5
✅ Executor: Signal Interpreter + Risk + SL + TP simples
✅ Protection Engine (hard limits desde o início)
✅ Cooldown Engine
✅ PostgreSQL para logs
✅ Testes unitários dos sub-engines do Executor
Meta: sistema operando em paper trading
```

### FASE 2 — Sistema Completo (Semanas 7–12)

```
✅ Pandora: 6 workers completos
✅ Pandora: 5 modelos com roteamento por tier
✅ Coherence Validator + Anomaly Detector
✅ Cache fingerprint com market state
✅ Entropy Engine ativo
✅ Safe Mode com 8 condições
✅ Fusion Engine com regime weights dinâmicos + context modifiers
✅ Tier Engine: Tiers 0–9 + decay automático
✅ Executor: Trailing Engine completo (4 modos)
✅ Executor: Position Manager completo
✅ Executor: Pyramiding Engine
✅ Executor: Hedge Engine
✅ Model Drift Detector
✅ Prompt Version Snapshot
✅ Grafana dashboard básico
Meta: backtests massivos com dados históricos
```

### FASE 3 — Sistemas Avançados (Semanas 13–20)

```
✅ Confidence Tracker (credibilidade por modelo)
✅ Shadow Mode paralelo ativo
✅ Hermes auditor batch completo
✅ Replay Engine tick-by-tick
✅ Adaptive weights (calibração offline via Hermes)
✅ Chaos testing (simula falhas de API, timeout, etc.)
✅ Dashboard completo com métricas por worker, tier, regime
✅ Cobertura de testes > 80%
Meta: sistema em produção com conta real pequena
```

---

## 15. PROMPTS PARA O AGENTE CLAUDE NO ANTIGRAVITY

### Prompt 1 — Pandora Completa

```
Crie a aplicação PANDORA em Python 3.12 — Motor Determinístico de Inferência
Contextual para trading quantitativo.

PANDORA é apenas uma das camadas de um sistema maior. Ela:
- Recebe MarketSnapshot (dados de mercado normalizados)
- Processa em 6 workers especializados usando APIs de LLM
- Retorna PandoraSignal (JSON estruturado) para o Fusion Engine

REGRAS ABSOLUTAS:
- LLMs nunca sugerem BUY/SELL — apenas scores em JSON
- Todos os prompts são hardcoded em arquivos .prompt — nunca gerados em runtime
- Temperature sempre 0.0 (máximo 0.1)
- Timeout 2.5s por chamada — nunca trava o sistema
- Workers completamente isolados entre si
- Validation pipeline: JSON → Schema → Range → Coherence → Anomaly

COMPONENTES A IMPLEMENTAR (nesta ordem):
1. models/schemas.py — PandoraSignal dataclass completo com prompt_versions
2. prompts/*.prompt — 6 arquivos com estrutura: Identidade + Proibições + Few-shot + Schema
3. providers/base_provider.py + 5 providers (OpenAI, Anthropic, Gemini, Qwen, DeepSeek)
4. providers/router.py — roteamento por worker + tier (low=fallback, high=primário+validador)
5. workers/base_worker.py — abstract com retry, timeout, fallback automático
6. workers/*.py — 6 workers (trend, momentum, regime, reversal, news, sentiment)
7. validators/pipeline.py — ValidationPipeline orquestrando 4 validators
8. validators/coherence_validator.py — penaliza contradições sem descartar
9. core/cache_manager.py — Redis fingerprint incluindo market_state no hash
10. core/entropy_engine.py — KS divergence entre workers → tier_penalty
11. core/safe_mode.py — 8 condições de ativação → cap tier 3
12. core/drift_detector.py — Kolmogorov-Smirnov para detectar drift de modelos
13. core/confidence_tracker.py — credibilidade dinâmica por modelo/worker
14. core/orchestrator.py — async, chama workers em paralelo, coleta, valida
15. api/main.py — FastAPI com POST /analyze retornando PandoraSignal
16. config/*.yaml — pesos, tiers, limites, roteamento

STACK: Python 3.12, FastAPI, AsyncIO, Pydantic v2, Redis, structlog
```

### Prompt 2 — Bot Executor Completo

```
Crie o BOT EXECUTOR em Python 3.12 para o sistema de trading quantitativo.

O Executor é o componente soberano do sistema. Ele:
- Recebe PandoraSignal (JSON da Pandora) via FastAPI ou Redis
- Interpreta cada campo com lógica matemática rígida
- Toma decisões operacionais sem improvisar
- Executa ordens no broker (MT5 ou Binance)
- Gerencia posições abertas continuamente

O Executor NÃO:
- Analisa mercado (isso é ML Engine + Pandora)
- Usa LLMs
- Improvisa ou cria regras novas em runtime
- Viola os hard limits do Protection Engine

COMPONENTES A IMPLEMENTAR (nesta ordem):
1. models/ — ExecutionContext, OpenPosition, PendingOrder, TradeRecord, TPPlan
2. protection_engine.py — Hard limits ABSOLUTOS (implementar primeiro, usado em tudo)
3. signal_interpreter.py — Traduz PandoraSignal → ExecutionContext
   - _resolve_direction(): convergência ML + Pandora
   - _assess_signal_quality(): EXCELLENT / GOOD / FAIR / POOR
4. risk_engine.py — Calcula lot baseado em tier + quality + volatility + drawdown
   - Kelly-like reduction por drawdown
   - Multipliers por quality, volatility, reversal_risk
5. sl_engine.py — SL dinâmico por modo (8 modos: fixed_tight → dynamic_adaptive)
   - ATR-based com multiplicadores por contexto
   - Nunca dentro do spread
6. tp_engine.py — TP adaptativo com parciais + runner
   - RR dinâmico por qualidade e momentum
   - Volumes de realização por tier
7. trailing_engine.py — 4 modos (fixed, adaptive, intelligent, momentum_based)
   - momentum_based: trailing solto com momentum alto, aperta ao cair
   - intelligent: trailing baseado em estrutura (EMA lenta)
8. position_manager.py — Gerencia posições abertas
   - Condições de fechar total (exaustão extrema, reversão, direção invertida)
   - Fechar parcial em exaustão moderada
   - Mover SL para breakeven
9. pyramiding_engine.py — Entradas adicionais quando mercado confirma
   - Checks: posição em lucro, momentum não desacelera, reversal baixo
   - Lote 50% do original
10. cooldown_engine.py — Controle de frequência entre trades
    - Dobra cooldown após loss, triplica após loss grande
    - Reduz cooldown após win excelente em tier alto
11. hedge_engine.py — Hedge defensivo (só tiers 1-3)
12. execution_engine.py — Orquestra todos os sub-engines
    - Protection → Cooldown → Interpreter → PositionManager → Risk → SL → TP → Execution
13. brokers/mt5_broker.py — Interface com MetaTrader 5
14. brokers/binance_broker.py — Interface com Binance Futures
15. config/tiers.yaml — Perfis completos dos 10 tiers (0–9)
16. config/hard_limits.yaml — Limites absolutos separados

STACK: Python 3.12, MetaTrader5, ccxt, structlog, PostgreSQL async
CRÍTICO: Testes unitários para risk_engine, sl_engine, tp_engine e protection_engine
```

### Prompt 3 — ML Engine + Fusion + Tier

```
Crie o ML ENGINE, FUSION ENGINE e TIER ENGINE em Python 3.12.

ML ENGINE:
- Feature engineering a partir do MarketSnapshot
- Ensemble: XGBoost + LightGBM (votação ponderada)
- Regime Detection: HMM com 5 estados (hmmlearn)
- Kalman Filter para suavização de tendência (filterpy)
- Saída: MLSignal com direction, confidence dupla, regime, momentum, risco

FUSION ENGINE:
- Recebe MLSignal + PandoraWorkerSignals + EntropyResult + context
- Pesos dinâmicos por regime (6 regimes, pesos diferentes para cada)
- Context modifiers independentes de LLM (spread, sessão, drawdown, notícias)
- Verificação de coerência ML ↔ Pandora (+5 se concordam, -10 se divergem)
- Entropy penalty (-30 se caótico, bloqueia se regime CHAOTIC)
- Saída: FusionResult com market_quality_score

TIER ENGINE:
- Score → Tier (tabela de thresholds)
- Decay automático: drawdown, losses, spread, sessão, notícia iminente, entropy
- Strategy mode selector: TREND_FOLLOW, MEAN_REVERSION, DEFENSIVE, SCALP, OBSERVATION
- Saída: tier final + decay aplicado + strategy_mode

STACK: Python 3.12, XGBoost, LightGBM, hmmlearn, filterpy, ta-lib, numpy, pandas, scipy
```

### Prompt 4 — Hermes + Shadow + Replay

```
Crie HERMES (auditor), SHADOW MODE e REPLAY ENGINE em Python 3.12.

HERMES:
- Processo batch — roda offline, nunca em tempo real
- Carrega logs de trades do PostgreSQL
- Chama Claude Sonnet com prompt de auditoria sistêmica
- Analisa: correlação workers vs resultado, tier decay, safe_mode, entropy, drift
- Sugere calibrações de peso (nunca aplica automaticamente)
- Saída: HermesReport em JSON

SHADOW MODE:
- Roda em paralelo com executor real
- Recebe o mesmo PandoraSignal
- Simula execução com parâmetros experimentais
- Salva comparação: tier real vs tier shadow, ação real vs ação shadow
- Nunca envia ordem ao broker

REPLAY ENGINE:
- Carrega PandoraSignals de uma sessão histórica
- Reprocessa com parâmetros atuais ou de teste
- Compara tier original vs tier replayed
- Gera ReplayReport para calibração do Hermes

STACK: Python 3.12, Anthropic SDK, PostgreSQL async, structlog
```

---

*PANDORA TRADING SYSTEM — Blueprint Completo v3.0*
*"Cada componente tem uma função. Nenhum improvisa. O sistema inteiro é maior que a soma das partes."*
