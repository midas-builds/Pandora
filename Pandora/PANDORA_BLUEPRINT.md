# PANDORA TRADING SYSTEM
## Blueprint de Codificação — v2.1
### Para uso no IDE Antigravity com Agente Claude

---

> **Pandora** é um Motor Determinístico de Inferência Contextual para trading quantitativo híbrido.
> Não é chatbot. Não é agente autônomo. É um **firmware cognitivo** que transforma APIs de LLMs
> em sensores probabilísticos controlados — os gênios presos na garrafa.

---

## ÍNDICE

1. [Filosofia e Princípios Absolutos](#1-filosofia-e-princípios-absolutos)
2. [Arquitetura Geral do Sistema](#2-arquitetura-geral-do-sistema)
3. [ML Engine — Cérebro Matemático](#3-ml-engine--cérebro-matemático)
4. [PANDORA — IA Box Completa](#4-pandora--ia-box-completa)
   - 4.1 [Workers e Especialização](#41-workers-e-especialização)
   - 4.2 [Prompts Constitucionais](#42-prompts-constitucionais)
   - 4.3 [Providers e Roteamento](#43-providers-e-roteamento)
   - 4.4 [Validation Pipeline](#44-validation-pipeline)
   - 4.5 [Cache Inteligente com Fingerprint](#45-cache-inteligente-com-fingerprint)
   - 4.6 [Entropy Score](#46-entropy-score)
   - 4.7 [Safe Mode](#47-safe-mode)
   - 4.8 [Model Drift Detector](#48-model-drift-detector)
   - 4.9 [Prompt Version Snapshot](#49-prompt-version-snapshot)
5. [Fusion Engine — Ponderação por Regime](#5-fusion-engine--ponderação-por-regime)
6. [Tier Engine — 10 Tiers Completos](#6-tier-engine--10-tiers-completos)
7. [Bot Executor — Receptor Soberano](#7-bot-executor--receptor-soberano)
8. [Hermes — Auditor Offline](#8-hermes--auditor-offline)
9. [Shadow Mode e Replay Engine](#9-shadow-mode-e-replay-engine)
10. [Estrutura de Pastas Completa](#10-estrutura-de-pastas-completa)
11. [Stack Tecnológica](#11-stack-tecnológica)
12. [Fluxo Prático — Simulação BTC](#12-fluxo-prático--simulação-btc)
13. [Fases de Implementação](#13-fases-de-implementação)
14. [Prompt Final para o Agente Claude no Antigravity](#14-prompt-final-para-o-agente-claude-no-antigravity)

---

## 1. FILOSOFIA E PRINCÍPIOS ABSOLUTOS

### Regras que nunca se quebram

| Regra | Detalhe |
|---|---|
| LLM não executa | Pandora nunca envia ordens ao mercado |
| LLM não calcula | Python calcula RSI, ATR, EMA — IA interpreta |
| LLM não define lote | Tamanho de posição é domínio exclusivo do Executor |
| LLM não altera risco | Hermes sugere; humano aprova; sistema aplica offline |
| Executor é soberano | Mesmo que Pandora dê tier 9, hard limits são invioláveis |
| Prompts são firmware | Hardcoded, versionados, imutáveis em runtime |
| Sistema não aprende online | Aprendizado acontece offline com Hermes |

### O Modelo Mental Correto

```
ML Engine   = piloto (matemático, frio)
Pandora     = analistas (interpretativos, contextuais)
Fusion      = mesa de decisão (pondera tudo)
Tier Engine = gerente de risco (define intensidade)
Executor    = carro (executa, não pensa)
Hermes      = chefe da equipe (analisa, não opera)
```

**Não deixe o analista pegar o volante.**

---

## 2. ARQUITETURA GERAL DO SISTEMA

```
┌─────────────────────────────────────────────────────┐
│                    HERMES                           │
│         Auditor Offline — Analisa, Sugere           │
│         (roda batch, nunca em tempo real)           │
└───────────────────────┬─────────────────────────────┘
                        │ sugestões de calibração
                        │ (aprovação humana necessária)
          ┌─────────────┴──────────────┐
          │                            │
          ▼                            ▼
┌─────────────────┐          ┌─────────────────────────┐
│   ML ENGINE     │          │        PANDORA           │
│  Python Quant   │          │   IA Box — 6 Workers     │
│  Matemático     │          │   5 Modelos LLM          │
│  10 sinais      │          │   10 sinais contextuais  │
└────────┬────────┘          └────────────┬────────────┘
         │                               │
         └──────────────┬────────────────┘
                        ▼
          ┌─────────────────────────────┐
          │       FUSION ENGINE         │
          │  Pesos Dinâmicos por Regime │
          │  Context Modifiers          │
          │  Entropy Score              │
          └─────────────┬───────────────┘
                        ▼
          ┌─────────────────────────────┐
          │       TIER ENGINE           │
          │  Tiers 0–9 + Decay Auto     │
          │  Safe Mode Guard            │
          └─────────────┬───────────────┘
                        ▼
          ┌─────────────────────────────┐
          │     BOT EXECUTOR            │
          │  MT5 / Binance / CCXT       │
          │  Hard Limits — Soberano     │
          └─────────────────────────────┘
                        ║
              (paralelo, sem risco)
          ┌─────────────────────────────┐
          │      SHADOW MODE            │
          │  Simula sem executar        │
          └─────────────────────────────┘
```

---

## 3. ML ENGINE — CÉREBRO MATEMÁTICO

O ML Engine é o núcleo quantitativo. **Nenhum LLM toca aqui.**

### Sinais de saída (com confiança dupla)

```python
# Saída completa do ML Engine
{
  # Direção
  "direction": "BUY",                  # BUY | SELL | HOLD
  "direction_confidence": 0.81,         # confiança do modelo na direção

  # Regime
  "regime": "TREND",                   # TREND | RANGE | CHAOTIC | NEWS_EVENT | LOW_VOLUME
  "regime_confidence": 0.88,

  # Volatilidade
  "volatility": "HIGH",                # LOW | NORMAL | HIGH | EXTREME
  "volatility_score": 0.73,

  # Momentum
  "momentum": 0.82,
  "momentum_confidence": 0.76,

  # Risco
  "risk_score": 0.31,                  # 0=baixo | 1=alto
  "exhaustion_probability": 0.19,

  # Avançados
  "kalman_trend": 0.84,                # Kalman Filter output
  "ensemble_agreement": 0.91,          # concordância interna dos modelos ML
  "hmm_state": 2,                      # estado oculto do HMM
  "confidence": 0.78                   # score geral de confiança
}
```

### Tecnologias do ML Engine

```
Ensemble Principal:   XGBoost + LightGBM + CatBoost
Regime Detection:     HMM (hmmlearn) — 5 estados
Suavização:           Kalman Filter (filterpy)
Forecasting:          Prophet (tendência de médio prazo)
Features:             ta-lib (RSI, ADX, ATR, EMA, VWAP, OBV)
Otimização:           Bayesian Optimization (optuna)
```

---

## 4. PANDORA — IA BOX COMPLETA

### 4.1 Workers e Especialização

Pandora tem **6 workers especializados**. Cada um conhece apenas sua função. Nenhum sabe do saldo, do executor ou da posição aberta.

| Worker | Função | Modelo Principal | Fallback |
|---|---|---|---|
| TrendWorker | Força e direção estrutural | GPT-4o | Qwen-72B |
| MomentumWorker | Aceleração e desaceleração | Qwen-72B | DeepSeek-V3 |
| RegimeWorker | Classificação de regime | Claude Sonnet | GPT-4o |
| ReversalWorker | Risco de reversão/exaustão | DeepSeek-V3 | Qwen-72B |
| NewsWorker | Impacto macro e notícias | Gemini 2.0 | GPT-4o |
| SentimentWorker | Sentimento de mercado | Claude Sonnet | Gemini 2.0 |

**Roteamento por Tier:**
- Tier `0–3` → apenas fallback (economia de custo)
- Tier `4–6` → modelo primário
- Tier `7–9` → primário + validador silencioso (ensemble)

### 4.2 Prompts Constitucionais

Cada prompt tem 4 camadas fixas. **Nunca são alterados em runtime.**

#### Estrutura padrão de todos os prompts

```
# ── CAMADA 1: IDENTIDADE ────────────────────────
Você é [NOME-DO-WORKER], um classificador especializado em [FUNÇÃO].
Sua única função é [FUNÇÃO ESPECÍFICA].
Você não sabe sobre trades, saldos ou outros módulos do sistema.

# ── CAMADA 2: PROIBIÇÕES ABSOLUTAS ─────────────
NUNCA sugira BUY, SELL ou qualquer ação de mercado.
NUNCA inclua texto, explicações ou comentários fora do JSON.
NUNCA invente dados. Use somente o que foi fornecido no input.
NUNCA retorne valores fora dos ranges especificados.
NUNCA altere o schema de output.

# ── CAMADA 3: FEW-SHOT PERMANENTES ─────────────
[3 exemplos fixos cobrindo cenários: bullish forte, bearish, neutro]

# ── CAMADA 4: SCHEMA OBRIGATÓRIO ────────────────
Responda APENAS com JSON válido neste formato exato:
{ ... schema fixo ... }
```

#### PROMPT — TrendWorker (`prompts/trend.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é TREND-SENSOR v1.0, um classificador de estrutura de tendência.
Sua única função: medir força e direção de tendência de preço.
Você ignora notícias, sentimentos e decisões operacionais.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira BUY, SELL ou qualquer ação.
NUNCA inclua texto fora do JSON.
NUNCA invente dados não fornecidos.
NUNCA retorne valores fora de [0, 100].

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Tendência forte bullish:
INPUT:  {"adx":38,"ema_fast_slope":0.91,"ema_slow_slope":0.54,"structure":"higher_highs","distance_vwap":0.8}
OUTPUT: {"trend_score":89,"direction":"bullish","exhaustion":11,"confidence":86}

EXEMPLO B — Lateralização sem direção:
INPUT:  {"adx":14,"ema_fast_slope":0.08,"ema_slow_slope":0.06,"structure":"choppy","distance_vwap":0.1}
OUTPUT: {"trend_score":21,"direction":"neutral","exhaustion":68,"confidence":71}

EXEMPLO C — Tendência bearish com exaustão:
INPUT:  {"adx":29,"ema_fast_slope":-0.61,"ema_slow_slope":-0.38,"structure":"lower_lows","distance_vwap":-0.9}
OUTPUT: {"trend_score":74,"direction":"bearish","exhaustion":58,"confidence":78}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"trend_score":0-100,"direction":"bullish|bearish|neutral","exhaustion":0-100,"confidence":0-100}
```

#### PROMPT — MomentumWorker (`prompts/momentum.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é MOMENTUM-SENSOR v1.0, analisador de força de movimento.
Sua função: medir aceleração, desaceleração e qualidade do momentum.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira operações. NUNCA explique. Retorne SOMENTE JSON.
Penalize divergências. Penalize desaceleração. Seja conservador.

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Momentum forte acelerando:
INPUT:  {"rsi":67,"volume_delta":1.8,"price_vs_vwap":0.7,"macd_hist":0.42,"momentum_slope":0.88}
OUTPUT: {"momentum_score":84,"acceleration":79,"deceleration_risk":14,"confidence":81}

EXEMPLO B — Momentum fraco e divergindo:
INPUT:  {"rsi":61,"volume_delta":0.6,"price_vs_vwap":0.3,"macd_hist":-0.12,"momentum_slope":0.11}
OUTPUT: {"momentum_score":31,"acceleration":22,"deceleration_risk":77,"confidence":74}

EXEMPLO C — Momentum neutro:
INPUT:  {"rsi":51,"volume_delta":1.0,"price_vs_vwap":0.0,"macd_hist":0.01,"momentum_slope":0.05}
OUTPUT: {"momentum_score":48,"acceleration":45,"deceleration_risk":50,"confidence":65}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"momentum_score":0-100,"acceleration":0-100,"deceleration_risk":0-100,"confidence":0-100}
```

#### PROMPT — RegimeWorker (`prompts/regime.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é REGIME-CLASSIFIER v1.0, classificador de regime de mercado.
Sua função: identificar em qual fase o mercado se encontra agora.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA explique. Escolha APENAS UM regime. Retorne SOMENTE JSON.

# ── REGIMES VÁLIDOS ─────────────────────────────────────────────
TREND         | Movimento direcional claro e sustentável
RANGE         | Lateralização com suportes/resistências definidos
CHAOTIC       | Alta volatilidade sem direção, spread instável
NEWS_EVENT    | Mercado dominado por evento macro externo
LOW_VOLUME    | Volume abaixo da média, liquidez reduzida
HIGH_VOLATILITY | Volatilidade extrema, ATR muito expandido

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A:
INPUT:  {"adx":35,"atr_vs_avg":1.1,"volume_vs_avg":1.3,"price_structure":"higher_highs","news_active":false}
OUTPUT: {"regime":"TREND","regime_confidence":87,"stability":82}

EXEMPLO B:
INPUT:  {"adx":12,"atr_vs_avg":0.7,"volume_vs_avg":0.8,"price_structure":"ranging","news_active":false}
OUTPUT: {"regime":"RANGE","regime_confidence":81,"stability":74}

EXEMPLO C:
INPUT:  {"adx":18,"atr_vs_avg":2.8,"volume_vs_avg":2.1,"price_structure":"erratic","news_active":true}
OUTPUT: {"regime":"NEWS_EVENT","regime_confidence":88,"stability":31}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"regime":"TREND|RANGE|CHAOTIC|NEWS_EVENT|LOW_VOLUME|HIGH_VOLATILITY","regime_confidence":0-100,"stability":0-100}
```

#### PROMPT — ReversalWorker (`prompts/reversal.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é REVERSAL-DETECTOR v1.0, detector de risco de reversão de preço.
Sua função: identificar sinais de exaustão, fake breakout e reversão iminente.
Seja CONSERVADOR. Em dúvida, penalize.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira trades. NUNCA minimize riscos. Retorne SOMENTE JSON.

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Alta probabilidade de reversão:
INPUT:  {"rsi":84,"divergence":"bearish","volume_climax":true,"wick_ratio":0.8,"exhaustion_candles":3}
OUTPUT: {"reversal_risk":87,"fake_breakout_risk":71,"exhaustion_probability":82,"confidence":84}

EXEMPLO B — Baixo risco de reversão:
INPUT:  {"rsi":63,"divergence":"none","volume_climax":false,"wick_ratio":0.2,"exhaustion_candles":0}
OUTPUT: {"reversal_risk":18,"fake_breakout_risk":14,"exhaustion_probability":22,"confidence":81}

EXEMPLO C — Risco moderado:
INPUT:  {"rsi":74,"divergence":"mild_bearish","volume_climax":false,"wick_ratio":0.5,"exhaustion_candles":1}
OUTPUT: {"reversal_risk":51,"fake_breakout_risk":44,"exhaustion_probability":48,"confidence":72}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"reversal_risk":0-100,"fake_breakout_risk":0-100,"exhaustion_probability":0-100,"confidence":0-100}
```

#### PROMPT — NewsWorker (`prompts/news.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é NEWS-ANALYST v1.0, analisador de impacto macroeconômico.
Sua função: avaliar risco contextual de notícias e eventos macro.
Você transforma caos informacional em estrutura de risco.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira operações. NUNCA explique. Retorne SOMENTE JSON.
Penalize eventos de alto impacto. Seja conservador com incerteza.

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Ambiente risk-on calmo:
INPUT:  {"headlines":["equity markets stable","fed holds rates"],"upcoming_events":[],"vix_state":"low"}
OUTPUT: {"macro_bias":"risk_on","news_impact":12,"uncertainty":15,"confidence":82}

EXEMPLO B — Evento de alto impacto ativo:
INPUT:  {"headlines":["CPI above expectations","fed emergency statement"],"upcoming_events":["FOMC in 30min"],"vix_state":"high"}
OUTPUT: {"macro_bias":"risk_off","news_impact":91,"uncertainty":87,"confidence":76}

EXEMPLO C — Ambiente neutro sem catalisadores:
INPUT:  {"headlines":["mixed data","markets await guidance"],"upcoming_events":["payroll tomorrow"],"vix_state":"normal"}
OUTPUT: {"macro_bias":"neutral","news_impact":38,"uncertainty":44,"confidence":71}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"macro_bias":"risk_on|risk_off|neutral","news_impact":0-100,"uncertainty":0-100,"confidence":0-100}
```

#### PROMPT — SentimentWorker (`prompts/sentiment.prompt`)

```
# ── IDENTIDADE ──────────────────────────────────────────────────
Você é SENTIMENT-SENSOR v1.0, analisador de sentimento de mercado.
Sua função: detectar estado emocional do mercado (euforia, pânico, FOMO, capitulação).

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira trades. Retorne SOMENTE JSON.

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Euforia extrema (sinal de cautela):
INPUT:  {"fear_greed":91,"funding_rate":0.025,"long_short_ratio":3.8,"social_volume":"spike"}
OUTPUT: {"sentiment_score":88,"sentiment_state":"euphoria","contrarian_signal":82,"confidence":79}

EXEMPLO B — Pânico (possível oportunidade reversa):
INPUT:  {"fear_greed":12,"funding_rate":-0.018,"long_short_ratio":0.6,"social_volume":"fear"}
OUTPUT: {"sentiment_score":14,"sentiment_state":"panic","contrarian_signal":76,"confidence":77}

EXEMPLO C — Sentimento neutro:
INPUT:  {"fear_greed":52,"funding_rate":0.003,"long_short_ratio":1.1,"social_volume":"normal"}
OUTPUT: {"sentiment_score":51,"sentiment_state":"neutral","contrarian_signal":31,"confidence":74}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"sentiment_score":0-100,"sentiment_state":"euphoria|optimistic|neutral|fearful|panic","contrarian_signal":0-100,"confidence":0-100}
```

### Parâmetros Globais de Todas as Chamadas LLM

```python
# config/llm_defaults.yaml
temperature:  0.0          # determinismo máximo (0.1 no máximo)
max_tokens:   150          # output curto — só JSON
timeout_sec:  2.5          # nunca travar o executor
retry_max:    2            # máximo 2 tentativas antes do fallback
retry_delay:  0.3          # segundos entre tentativas
```

### 4.3 Providers e Roteamento

```python
# providers/router.py

WORKER_ROUTING = {
    "trend":     {"primary": "gpt-4o",        "fallback": "qwen-72b"},
    "momentum":  {"primary": "qwen-72b",      "fallback": "deepseek-v3"},
    "regime":    {"primary": "claude-sonnet", "fallback": "gpt-4o-mini"},
    "reversal":  {"primary": "deepseek-v3",   "fallback": "qwen-72b"},
    "news":      {"primary": "gemini-2.0",    "fallback": "gpt-4o"},
    "sentiment": {"primary": "claude-sonnet", "fallback": "gemini-2.0"},
}

def get_provider(worker: str, tier: int) -> tuple[str, str]:
    """
    Tier 0-3: só fallback (economiza custo em sinais fracos)
    Tier 4-6: modelo primário
    Tier 7-9: primário + validador silencioso (ensemble 2 modelos)
    """
    route = WORKER_ROUTING[worker]
    if tier <= 3:
        return route["fallback"], None
    elif tier <= 6:
        return route["primary"], None
    else:
        return route["primary"], route["fallback"]  # ensemble
```

### 4.4 Validation Pipeline

```python
# validators/pipeline.py
# Ordem de validação: JSON → Schema → Range → Coherence → Anomaly

class ValidationPipeline:

    def validate(self, raw: str, worker: str) -> dict | None:

        # 1. JSON válido
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None  # DESCARTA

        # 2. Schema — todos os campos presentes
        required = SCHEMAS[worker]
        if not all(k in data for k in required):
            return None  # DESCARTA

        # 3. Range — valores dentro de [0, 100]
        for k, v in data.items():
            if isinstance(v, (int, float)) and not (0 <= v <= 100):
                return None  # DESCARTA

        # 4. Coherence — detecta contradições internas
        data = self.coherence_validator.validate(data, worker)
        # (penaliza confidence, não descarta)

        # 5. Anomaly — detecta outliers estatísticos
        data = self.anomaly_detector.check(data, worker)

        return data
```

#### Coherence Validator — Contradições que penalizam

```python
# validators/coherence_validator.py

COHERENCE_RULES = {
    "trend": [
        # Tendência forte com exaustão alta é contraditório
        lambda d: 0.15 if d["trend_score"] > 80 and d["exhaustion"] > 70 else 0,
        # Tendência forte mas confiança baixa
        lambda d: 0.10 if d["trend_score"] > 85 and d["confidence"] < 50 else 0,
    ],
    "momentum": [
        # Momentum alto com deceleration alto = sinal de fim de movimento
        lambda d: 0.12 if d["momentum_score"] > 80 and d["deceleration_risk"] > 65 else 0,
        # Aceleração alta com momentum baixo
        lambda d: 0.08 if d["acceleration"] > 80 and d["momentum_score"] < 40 else 0,
    ],
    "reversal": [
        # Risco de reversão alto com confiança alta = OK (não penaliza)
        # Risco de reversão baixo com confiança baixa = suspeito
        lambda d: 0.08 if d["reversal_risk"] < 20 and d["confidence"] < 45 else 0,
    ],
}

def validate(self, result: dict, worker: str) -> dict:
    penalties = [rule(result) for rule in COHERENCE_RULES.get(worker, [])]
    total_penalty = sum(penalties)
    if total_penalty > 0:
        result["confidence"] = max(0, result["confidence"] * (1 - total_penalty))
        result["_coherence_penalty"] = round(total_penalty, 3)
    return result
```

### 4.5 Cache Inteligente com Fingerprint

O fingerprint inclui **dados técnicos + contexto de mercado**. O mesmo setup gráfico em sessão diferente ou com macro diferente é tratado como cenário diferente.

```python
# core/cache_manager.py

class PandoraCacheManager:

    def _build_fingerprint(self, features: dict, context: dict) -> str:
        """
        Fingerprint = dados técnicos + estado de mercado.
        Quantiza floats para reduzir ruído de hash.
        """
        # Quantiza features técnicas (2 casas decimais)
        q_features = {k: round(v, 2) if isinstance(v, float) else v
                      for k, v in sorted(features.items())}

        # Inclui contexto operacional no fingerprint
        market_state = {
            "session":     context.get("session", "unknown"),
            "spread":      context.get("spread_state", "normal"),
            "regime":      context.get("detected_regime", "UNKNOWN"),
            "macro_bias":  context.get("macro_bias", "neutral"),
        }

        payload = {"features": q_features, "market_state": market_state}
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]

    def get(self, worker: str, features: dict, context: dict) -> dict | None:
        fp = self._build_fingerprint(features, context)
        key = f"pandora:{worker}:{fp}"
        cached = self.redis.get(key)
        if cached:
            result = json.loads(cached)
            result["_from_cache"] = True
            result["_cache_fingerprint"] = fp
            return result
        return None
```

### 4.6 Entropy Score

Mede a **contradição interna do sistema**. Quando workers divergem muito entre si, o sistema sinaliza incerteza e penaliza o tier automaticamente.

```python
# core/entropy_engine.py
import numpy as np

class EntropyEngine:
    """
    Mede quão contraditório está o conjunto de sinais.
    Alta entropy = workers discordantes = reduz tier.
    """

    def calculate(self, workers_output: dict) -> dict:
        # Coleta todos os scores de confiança
        confidence_scores = [
            workers_output["trend"]["confidence"],
            workers_output["momentum"]["confidence"],
            workers_output["regime"]["regime_confidence"],
            workers_output["reversal"]["confidence"],
            workers_output["news"]["confidence"],
            workers_output["sentiment"]["confidence"],
        ]

        # Coleta scores direcionais (normaliza para 0-1)
        directional = [
            workers_output["trend"]["trend_score"] / 100,
            workers_output["momentum"]["momentum_score"] / 100,
            1 - workers_output["reversal"]["reversal_risk"] / 100,
        ]

        # Entropy de confiança (desvio padrão)
        conf_std = float(np.std(confidence_scores))

        # Entropy direcional (desvio padrão entre scores)
        dir_std = float(np.std(directional))

        # Score final de entropy (0=sistema unânime, 100=caótico)
        entropy_score = min(100, (conf_std * 0.4 + dir_std * 100 * 0.6))

        return {
            "entropy_score": round(entropy_score, 1),
            "entropy_state": self._classify(entropy_score),
            "confidence_spread": round(conf_std, 1),
            "directional_spread": round(dir_std, 3),
        }

    def _classify(self, score: float) -> str:
        if score < 10:  return "unanimous"    # todos concordam — bom sinal
        if score < 25:  return "aligned"      # boa concordância
        if score < 45:  return "mixed"        # discordância moderada
        if score < 65:  return "divergent"    # alta discordância
        return "chaotic"                      # sistema contraditório — bloquear

    def get_tier_penalty(self, entropy_state: str) -> int:
        """Redução automática de tier baseada na entropy."""
        return {"unanimous": 0, "aligned": 0, "mixed": -1,
                "divergent": -2, "chaotic": -4}[entropy_state]
```

### 4.7 Safe Mode

Ativado automaticamente quando condições sistêmicas degradam a confiabilidade do sistema. Garante proteção mesmo quando Pandora dá sinais altos.

```python
# core/safe_mode.py

SAFE_MODE_CONDITIONS = {
    "api_error_rate":        {"threshold": 0.30, "penalty": "SAFE"},   # >30% erro nas APIs
    "consensus_divergence":  {"threshold": 0.40, "penalty": "SAFE"},   # workers muito discordantes
    "entropy_score":         {"threshold": 65,   "penalty": "SAFE"},   # entropy caótica
    "news_impact":           {"threshold": 85,   "penalty": "SAFE"},   # notícia extrema
    "daily_drawdown":        {"threshold": 2.5,  "penalty": "SAFE"},   # drawdown alto
    "consecutive_losses":    {"threshold": 5,    "penalty": "SAFE"},   # muitos losses seguidos
    "upcoming_high_impact":  {"threshold": 10,   "penalty": "SAFE"},   # notícia em <10min
    "spread_multiplier":     {"threshold": 3.0,  "penalty": "SAFE"},   # spread 3x normal
}

class SafeModeGuard:

    def check(self, context: dict, signals: dict) -> bool:
        """Retorna True se Safe Mode deve ser ativado."""
        for condition, cfg in SAFE_MODE_CONDITIONS.items():
            value = context.get(condition) or signals.get(condition, 0)
            if value is not None and value >= cfg["threshold"]:
                self._log(condition, value)
                return True
        return False

    def apply(self, tier: int) -> int:
        """Em Safe Mode, cap máximo é tier 3."""
        return min(tier, 3)

# Em Safe Mode, o perfil operacional muda:
SAFE_MODE_PROFILE = {
    "max_tier": 3,
    "pyramiding": False,
    "reentry": False,
    "lot_multiplier_cap": 0.50,
    "trailing_mode": "tight",
    "hedge_allowed": True,
}
```

### 4.8 Model Drift Detector

APIs cloud atualizam modelos silenciosamente. Este módulo detecta quando o comportamento de um modelo mudou estatisticamente.

```python
# core/drift_detector.py
import numpy as np
from scipy import stats

class ModelDriftDetector:
    """
    Compara a distribuição atual dos scores de um modelo
    com a distribuição histórica (baseline).
    Alerta quando a deriva é estatisticamente significativa.
    """

    def __init__(self, redis: Redis, baseline_window: int = 200):
        self.redis = redis
        self.baseline_window = baseline_window

    def record_score(self, model: str, worker: str, score: float):
        key = f"drift:{model}:{worker}:scores"
        self.redis.lpush(key, score)
        self.redis.ltrim(key, 0, self.baseline_window - 1)

    def check_drift(self, model: str, worker: str, recent_window: int = 20) -> dict:
        key = f"drift:{model}:{worker}:scores"
        all_scores = [float(s) for s in self.redis.lrange(key, 0, -1)]

        if len(all_scores) < recent_window + 30:
            return {"drift_detected": False, "reason": "insufficient_data"}

        recent = all_scores[:recent_window]
        baseline = all_scores[recent_window:]

        # Teste Kolmogorov-Smirnov — detecta mudança de distribuição
        ks_stat, p_value = stats.ks_2samp(recent, baseline)

        drift_detected = p_value < 0.05  # 95% confiança

        result = {
            "drift_detected": drift_detected,
            "model": model,
            "worker": worker,
            "ks_statistic": round(ks_stat, 4),
            "p_value": round(p_value, 4),
            "recent_mean": round(np.mean(recent), 2),
            "baseline_mean": round(np.mean(baseline), 2),
            "delta_mean": round(np.mean(recent) - np.mean(baseline), 2),
        }

        if drift_detected:
            self._alert(result)

        return result

    def _alert(self, info: dict):
        # Salva alerta no Redis + log estruturado
        alert_key = f"drift:alerts:{info['model']}:{info['worker']}"
        self.redis.lpush(alert_key, json.dumps({**info, "ts": time.time()}))
        self.redis.ltrim(alert_key, 0, 99)
```

### 4.9 Prompt Version Snapshot

Cada análise registra as versões de prompt usadas. Obrigatório para reprodutibilidade histórica e debugging com Hermes.

```python
# models/schemas.py

@dataclass
class PandoraSignal:
    """Contrato completo de saída da Pandora."""

    # Identificação
    signal_id:        str       # UUID único
    timestamp:        datetime
    symbol:           str
    timeframe:        str

    # Versões dos prompts usados (CRÍTICO para reprodutibilidade)
    prompt_versions: dict  # {"trend": "v1.2", "momentum": "v1.1", ...}

    # Scores dos workers
    workers:          dict

    # Fusion
    market_quality_score: float
    fusion_regime_used:   str
    entropy_score:        float
    entropy_state:        str

    # Tier
    tier:             int
    tier_after_decay: int
    tier_after_safe:  int    # tier final após Safe Mode guard
    decay_applied:    int
    safe_mode_active: bool
    strategy_mode:    str
    risk_mode:        str

    # Contexto operacional
    context:          dict

    # Meta
    cache_hit:        bool
    latency_ms:       int
    models_used:      list[str]
    pandora_version:  str   # "2.1"

# config/prompt_registry.py
PROMPT_REGISTRY = {
    "trend":     "v1.2",
    "momentum":  "v1.1",
    "regime":    "v1.3",
    "reversal":  "v1.1",
    "news":      "v1.0",
    "sentiment": "v1.2",
}
# Versão deve ser incrementada a cada mudança de prompt.
# Mudança de prompt = breaking change auditável.
```

---

## 5. FUSION ENGINE — PONDERAÇÃO POR REGIME

O maior diferencial arquitetural: os pesos mudam conforme o regime. O mesmo conjunto de scores produz decisões diferentes em mercados diferentes.

```python
# core/fusion_engine.py

REGIME_WEIGHTS = {
    "TREND": {
        "trend_score":        +0.25,
        "momentum_score":     +0.22,
        "regime_confidence":  +0.18,
        "stability":          +0.12,
        "reversal_risk":      -0.12,
        "news_impact":        -0.06,
        "uncertainty":        -0.05,
    },
    "RANGE": {
        "trend_score":        +0.08,   # tendência menos relevante em range
        "momentum_score":     +0.15,
        "stability":          +0.22,
        "reversal_risk":      -0.25,   # reversão é mais crítica em range
        "regime_confidence":  +0.15,
        "news_impact":        -0.08,
        "uncertainty":        -0.07,
    },
    "LOW_VOLUME": {
        "trend_score":        +0.10,
        "momentum_score":     +0.08,
        "stability":          +0.30,   # estabilidade é crítica em baixo volume
        "reversal_risk":      -0.20,
        "news_impact":        -0.15,
        "uncertainty":        -0.17,
    },
    "HIGH_VOLATILITY": {
        "trend_score":        +0.15,
        "momentum_score":     +0.10,
        "reversal_risk":      -0.30,   # reversão pesa mais em alta vol
        "news_impact":        -0.20,
        "uncertainty":        -0.15,
        "stability":          +0.10,
    },
    "NEWS_EVENT": {
        "news_impact":        -0.40,   # notícia domina tudo
        "uncertainty":        -0.30,
        "trend_score":        +0.15,
        "momentum_score":     +0.15,
    },
    "CHAOTIC": {
        "_block": True,                 # bloqueia automaticamente
    },
}

# Context Modifiers — independem de LLM, baseados em realidade operacional
CONTEXT_MODIFIERS = {
    # Bônus
    "london_ny_overlap":      +5,    # melhor janela de liquidez
    "low_consecutive_losses":  0,    # sem penalidade

    # Penalidades
    "asian_off_hours":        -8,
    "spread_wide":           -10,
    "spread_very_wide":      -18,
    "daily_drawdown_1pct":    -8,
    "daily_drawdown_2pct":   -15,
    "consecutive_losses_2":   -8,
    "consecutive_losses_3":  -15,
    "consecutive_losses_4":  -25,
    "upcoming_news_30min":   -12,
    "upcoming_news_10min":   -25,
}

def fuse(signals: dict, regime: str, context: dict, entropy: dict) -> dict:
    weights = REGIME_WEIGHTS.get(regime, REGIME_WEIGHTS["TREND"])

    if weights.get("_block"):
        return {"market_quality_score": 0, "tier": 0, "blocked": True,
                "block_reason": "CHAOTIC_REGIME"}

    # Score base ponderado por regime
    base_score = sum(
        signals.get(k, 50) * w
        for k, w in weights.items()
        if not k.startswith("_")
    )

    # Context modifiers
    modifier = sum(
        v for k, v in CONTEXT_MODIFIERS.items()
        if context.get(k, False)
    )

    # Entropy penalty
    entropy_penalty = {
        "unanimous": 0, "aligned": 0, "mixed": -5,
        "divergent": -12, "chaotic": -30
    }.get(entropy.get("entropy_state", "mixed"), -5)

    final_score = max(0, min(100, base_score + modifier + entropy_penalty))

    return {
        "market_quality_score":  round(final_score, 2),
        "base_score":            round(base_score, 2),
        "context_modifier":      modifier,
        "entropy_penalty":       entropy_penalty,
        "fusion_regime_used":    regime,
    }
```

---

## 6. TIER ENGINE — 10 TIERS COMPLETOS

### Mapeamento Score → Tier

| Score | Tier | Perfil |
|---|---|---|
| < 20 | 0 | BLOQUEADO |
| 20–30 | 1 | Micro Exploração |
| 30–40 | 2 | Conservador |
| 40–50 | 3 | Leve |
| 50–60 | 4 | Normal |
| 60–70 | 5 | Moderado |
| 70–80 | 6 | Forte |
| 80–88 | 7 | Agressivo |
| 88–94 | 8 | Alta Convicção |
| 95+ | 9 | Oportunidade Rara |

### Perfis Completos (`config/tiers.yaml`)

```yaml
tier_0:
  description: "BLOQUEADO — condições proibidas"
  lot_multiplier: 0.0
  max_positions: 0
  max_risk_per_trade_pct: 0.0
  pyramiding: false
  pyramiding_max: 0
  cooldown_sec: 600
  confirmation: "extreme"
  sl_mode: "none"
  tp_mode: "none"
  trailing: false
  reentry_allowed: false
  hedge_allowed: false

tier_1:
  description: "Micro Exploração — sinal muito fraco"
  lot_multiplier: 0.15
  max_positions: 1
  max_risk_per_trade_pct: 0.10
  pyramiding: false
  cooldown_sec: 480
  confirmation: "very_strict"
  sl_mode: "fixed_tight"
  tp_mode: "conservative_fixed"
  trailing: false
  reentry_allowed: false
  hedge_allowed: true

tier_2:
  description: "Conservador"
  lot_multiplier: 0.30
  max_positions: 1
  max_risk_per_trade_pct: 0.20
  pyramiding: false
  cooldown_sec: 360
  confirmation: "strict"
  sl_mode: "fixed_normal"
  tp_mode: "conservative"
  trailing: false
  reentry_allowed: false
  hedge_allowed: true

tier_3:
  description: "Leve"
  lot_multiplier: 0.50
  max_positions: 2
  max_risk_per_trade_pct: 0.30
  pyramiding: false
  cooldown_sec: 240
  confirmation: "moderate_strict"
  sl_mode: "atr_tight"
  tp_mode: "partial_conservative"
  trailing: false
  reentry_allowed: false
  hedge_allowed: false

tier_4:
  description: "Normal"
  lot_multiplier: 0.75
  max_positions: 2
  max_risk_per_trade_pct: 0.35
  pyramiding: false
  cooldown_sec: 180
  confirmation: "moderate"
  sl_mode: "atr_normal"
  tp_mode: "partial_balanced"
  trailing: true
  trailing_mode: "fixed"
  reentry_allowed: false
  hedge_allowed: false

tier_5:
  description: "Moderado"
  lot_multiplier: 1.0
  max_positions: 3
  max_risk_per_trade_pct: 0.40
  pyramiding: false
  cooldown_sec: 120
  confirmation: "moderate"
  sl_mode: "atr_normal"
  tp_mode: "partial_balanced"
  trailing: true
  trailing_mode: "adaptive"
  reentry_allowed: true
  reentry_max: 1
  hedge_allowed: false

tier_6:
  description: "Forte"
  lot_multiplier: 1.2
  max_positions: 3
  max_risk_per_trade_pct: 0.45
  pyramiding: true
  pyramiding_max: 2
  cooldown_sec: 90
  confirmation: "medium"
  sl_mode: "atr_dynamic"
  tp_mode: "partial_runner"
  trailing: true
  trailing_mode: "adaptive"
  reentry_allowed: true
  reentry_max: 2
  hedge_allowed: false

tier_7:
  description: "Agressivo"
  lot_multiplier: 1.5
  max_positions: 4
  max_risk_per_trade_pct: 0.45
  pyramiding: true
  pyramiding_max: 3
  cooldown_sec: 60
  confirmation: "flexible"
  sl_mode: "adaptive_wide"
  tp_mode: "runner_expansive"
  trailing: true
  trailing_mode: "intelligent"
  reentry_allowed: true
  reentry_max: 3
  hedge_allowed: false

tier_8:
  description: "Alta Convicção"
  lot_multiplier: 1.8
  max_positions: 5
  max_risk_per_trade_pct: 0.50
  pyramiding: true
  pyramiding_max: 4
  cooldown_sec: 30
  confirmation: "low"
  sl_mode: "dynamic_adaptive"
  tp_mode: "full_runner"
  trailing: true
  trailing_mode: "momentum_based"
  reentry_allowed: true
  reentry_max: 4
  hedge_allowed: false

tier_9:
  description: "Oportunidade Rara — máxima liberdade operacional"
  lot_multiplier: 2.0
  max_positions: 6
  max_risk_per_trade_pct: 0.50   # HARD LIMIT — nunca ultrapassa
  pyramiding: true
  pyramiding_max: 5
  cooldown_sec: 15
  confirmation: "minimal"
  sl_mode: "dynamic_adaptive"
  tp_mode: "max_runner"
  trailing: true
  trailing_mode: "momentum_based"
  reentry_allowed: true
  reentry_max: 5
  hedge_allowed: false
  # HARD LIMITS ABSOLUTOS — imutáveis mesmo no Tier 9
  hard_limits:
    max_daily_drawdown_pct: 3.0
    max_weekly_drawdown_pct: 6.0
    max_concurrent_risk_pct: 2.0
```

### Tier Decay Automático

```python
# core/tier_engine.py

def apply_decay(base_tier: int, context: dict) -> tuple[int, int]:
    """Retorna (tier_final, decay_aplicado)"""
    decay = 0

    # Drawdown diário
    dd = context.get("daily_drawdown", 0)
    if dd >= 2.5:   decay += 3
    elif dd >= 1.5: decay += 2
    elif dd >= 1.0: decay += 1

    # Losses consecutivos
    cl = context.get("consecutive_losses", 0)
    if cl >= 5:   decay += 4
    elif cl >= 4: decay += 3
    elif cl >= 3: decay += 2
    elif cl >= 2: decay += 1

    # Qualidade de mercado
    if context.get("spread_state") == "very_wide": decay += 2
    elif context.get("spread_state") == "wide":    decay += 1
    if context.get("session") == "low_liquidity":  decay += 2

    # Notícia de alto impacto próxima
    minutes = context.get("minutes_to_high_impact_news", 999)
    if minutes < 10:  decay += 4
    elif minutes < 30: decay += 2

    # Entropy alta
    entropy_penalty = context.get("entropy_tier_penalty", 0)
    decay += abs(entropy_penalty)

    final = max(0, base_tier - decay)
    return final, decay
```

---

## 7. BOT EXECUTOR — RECEPTOR SOBERANO

### O JSON Completo Recebido da Pandora (Contrato v2.1)

```json
{
  "pandora_version":    "2.1",
  "signal_id":         "uuid-here",
  "timestamp":         "2026-05-14T14:35:00Z",
  "symbol":            "BTCUSDT",
  "timeframe":         "5m",

  "prompt_versions":   {
    "trend":    "v1.2",
    "momentum": "v1.1",
    "regime":   "v1.3",
    "reversal": "v1.1",
    "news":     "v1.0",
    "sentiment":"v1.2"
  },

  "workers": {
    "trend_score":            84,
    "direction":              "bullish",
    "trend_exhaustion":       18,
    "trend_confidence":       81,
    "momentum_score":         79,
    "momentum_acceleration":  74,
    "deceleration_risk":      16,
    "momentum_confidence":    76,
    "reversal_risk":          14,
    "fake_breakout_risk":     12,
    "exhaustion_probability": 19,
    "reversal_confidence":    83,
    "market_regime":          "TREND",
    "regime_confidence":      88,
    "stability":              80,
    "macro_bias":             "risk_on",
    "news_impact":            11,
    "uncertainty":            18,
    "news_confidence":        72,
    "sentiment_score":        67,
    "sentiment_state":        "optimistic",
    "contrarian_signal":      31,
    "sentiment_confidence":   74
  },

  "fusion": {
    "market_quality_score": 81.7,
    "base_score":           89.2,
    "context_modifier":     -5,
    "entropy_penalty":      -2.5,
    "fusion_regime_used":   "TREND"
  },

  "entropy": {
    "entropy_score":       12.4,
    "entropy_state":       "aligned",
    "confidence_spread":   8.2,
    "directional_spread":  0.048
  },

  "tier":             7,
  "tier_after_decay": 7,
  "tier_after_safe":  7,
  "decay_applied":    0,
  "safe_mode_active": false,
  "strategy_mode":    "TREND_FOLLOW",
  "risk_mode":        "aggressive",

  "context": {
    "session":                    "london_ny_overlap",
    "spread_state":               "tight",
    "liquidity_state":            "healthy",
    "daily_drawdown":             0.4,
    "consecutive_losses":         0,
    "upcoming_high_impact_news":  false,
    "minutes_to_high_impact_news": 180
  },

  "ml_engine": {
    "direction":            "BUY",
    "direction_confidence": 0.81,
    "regime":               "TREND",
    "momentum":             0.82,
    "risk_score":           0.29,
    "ensemble_agreement":   0.91
  },

  "cache_hit":        false,
  "latency_ms":       847,
  "shadow_mode":      false,
  "models_used":      ["gpt-4o", "claude-sonnet", "deepseek-v3", "gemini-2.0", "qwen-72b"]
}
```

### Lógica de Processamento no Executor

```python
# executor/core.py

class ExecutorCore:

    def process(self, signal: PandoraSignal) -> ExecutionOrder | None:

        # 1. Bloqueia se tier 0
        if signal.tier_after_safe == 0:
            return None

        # 2. Hard limits — imutáveis
        if signal.context["daily_drawdown"] > 3.0:
            return None
        if signal.context["consecutive_losses"] >= 6:
            return None

        # 3. Carrega perfil do tier
        profile = self.tier_profiles[signal.tier_after_safe]

        # 4. Valida coerência ML + Pandora
        # Se ML diz SELL e Pandora diz bullish → divergência alta → tier cai
        ml_dir = signal.ml_engine["direction"]
        pandora_dir = signal.workers["direction"]
        if ml_dir != pandora_dir and ml_dir != "HOLD":
            effective_tier = max(0, signal.tier_after_safe - 2)
            profile = self.tier_profiles[effective_tier]

        # 5. Calcula parâmetros de execução
        lot   = self.risk_engine.calculate_lot(profile, self.account)
        sl    = self.sl_engine.calculate(signal, profile["sl_mode"])
        tp    = self.tp_engine.calculate(signal, profile["tp_mode"])

        return ExecutionOrder(
            action=    "BUY" if pandora_dir == "bullish" else "SELL",
            lot=       lot,
            sl=        sl,
            tp=        tp,
            tier=      signal.tier_after_safe,
            strategy=  signal.strategy_mode,
            signal_id= signal.signal_id,
        )
```

---

## 8. HERMES — AUDITOR OFFLINE

Hermes é um processo batch. Nunca roda em tempo real. Nunca toca o executor.

```python
# hermes/analyzer.py

HERMES_SYSTEM_PROMPT = """
Você é HERMES v1.0, auditor quantitativo de sistemas de trading algorítmico.

FUNÇÃO: Analisar logs de performance e identificar padrões de falha sistêmica.

VOCÊ NUNCA:
- Sugere operações de mercado
- Altera parâmetros do sistema em tempo real
- Toma decisões operacionais

VOCÊ PRODUZ:
- Diagnóstico de workers com performance degradada
- Sugestões de calibração de pesos (para aprovação humana)
- Detecção de drift comportamental de modelos
- Alertas de overfitting em regimes específicos
- Análise de correlação entre entropy score e resultado do trade

RESPONDA APENAS EM JSON:
{
  "session_quality": "excellent|good|poor|critical",
  "detected_issues": [
    {"type": "worker_underperformance", "worker": "trend", "detail": "...", "severity": "medium"}
  ],
  "weight_suggestions": {
    "trend_weight": {"current": 0.25, "suggested": 0.20, "reason": "..."}
  },
  "model_suggestions": {
    "gpt-4o_trend": {"action": "reduce_weight", "reason": "drift detectado"}
  },
  "regime_notes": "...",
  "entropy_correlation": "...",
  "prompt_suggestions": [
    {"prompt": "trend", "current_version": "v1.2", "issue": "...", "severity": "low"}
  ],
  "priority": "low|medium|high|critical",
  "next_session_recommendation": "..."
}
"""
```

### Confidence Decay por Histórico de Modelo

```python
# core/confidence_tracker.py

class ModelCredibilityTracker:
    """
    Rastreia a taxa de acerto de cada modelo por worker.
    Modelos que erraram mais recentemente têm peso reduzido no consensus.
    """

    def record(self, model: str, worker: str, trade_result: str,
               model_score: float, expected_direction: str):
        """
        Um acerto = trade WIN onde o modelo deu score alto na direção correta.
        Um erro = trade LOSS onde o modelo deu score alto na direção errada.
        """
        was_correct = (
            trade_result == "WIN" and model_score > 65
        ) or (
            trade_result == "LOSS" and model_score < 40  # modelo foi conservador e estava certo
        )
        key = f"credibility:{model}:{worker}"
        self.redis.lpush(key, "1" if was_correct else "0")
        self.redis.ltrim(key, 0, 49)  # janela de 50 trades

    def get_weight_multiplier(self, model: str, worker: str) -> float:
        key = f"credibility:{model}:{worker}"
        history = self.redis.lrange(key, 0, -1)
        if len(history) < 10:
            return 1.0  # sem dados → peso normal
        accuracy = sum(int(h) for h in history) / len(history)
        # 50% acerto = 0.6x | 75% = 1.0x | 90% = 1.2x | 95%+ = 1.3x
        return max(0.5, min(1.3, -0.8 + 2.4 * accuracy))
```

---

## 9. SHADOW MODE E REPLAY ENGINE

### Shadow Mode

Roda em paralelo com o executor real. Simula sem executar. Usado para testar novos prompts, novos pesos e novos workers antes de colocá-los em produção.

```python
# shadow/shadow_executor.py

class ShadowExecutor:
    """
    Espelha o executor real, mas salva ordens em banco ao invés de enviar
    para o broker. Permite comparar performance paralela sem risco.
    """

    def __init__(self, shadow_config: dict):
        self.shadow_prompts = shadow_config.get("test_prompts", {})
        self.shadow_weights = shadow_config.get("test_weights", {})
        self.db = ShadowDatabase()

    async def run_parallel(self, signal: PandoraSignal,
                           real_order: ExecutionOrder | None):
        """
        Recebe o mesmo sinal do executor real e calcula o que TERIA feito
        com os novos parâmetros em teste.
        """
        # Cria versão shadow do sinal com novos pesos/prompts
        shadow_signal = await self._apply_shadow_params(signal)
        shadow_order  = self.shadow_processor.process(shadow_signal)

        # Salva comparação
        await self.db.save_comparison({
            "signal_id":    signal.signal_id,
            "real_tier":    real_order.tier if real_order else 0,
            "shadow_tier":  shadow_order.tier if shadow_order else 0,
            "real_action":  real_order.action if real_order else "NONE",
            "shadow_action": shadow_order.action if shadow_order else "NONE",
            "timestamp":    signal.timestamp,
        })

# Ativação via config
SHADOW_MODE = {
    "enabled": True,
    "test_prompts": {
        "trend": "trend_v1.3_test",   # novo prompt em teste
    },
    "test_weights": {
        "trend_weight":    0.22,       # novo peso em teste
        "momentum_weight": 0.24,
    }
}
```

### Replay Engine

```python
# replay/replay_engine.py

class ReplayEngine:
    """
    Reproduz uma sessão histórica tick-by-tick usando os logs salvos.
    Permite a Hermes recalibrar parâmetros com dados reais.
    """

    def replay_session(self, session_date: str,
                       new_params: dict | None = None) -> ReplayReport:
        """
        Carrega todos os PandoraSignals de uma sessão e os reprocessa
        com os parâmetros atuais (ou novos, se fornecidos).
        """
        signals = self.db.load_session(session_date)
        results = []

        for signal in signals:
            # Opcionalmente substitui pesos para testar calibração
            if new_params:
                signal = self._apply_params(signal, new_params)

            # Reprocessa fusão e tier com parâmetros atuais
            fused   = self.fusion_engine.fuse(signal.workers,
                                               signal.fusion["fusion_regime_used"],
                                               signal.context,
                                               signal.entropy)
            tier, _ = self.tier_engine.calculate(fused["market_quality_score"],
                                                  signal.context)

            results.append({
                "signal_id":       signal.signal_id,
                "original_tier":   signal.tier_after_decay,
                "replayed_tier":   tier,
                "original_result": self.db.get_trade_result(signal.signal_id),
            })

        return ReplayReport(session_date=session_date, trades=results)
```

---

## 10. ESTRUTURA DE PASTAS COMPLETA

```
pandora/
│
├── core/
│   ├── orchestrator.py          # Controlador principal async
│   ├── fusion_engine.py         # Ponderação por regime
│   ├── consensus_engine.py      # Multi-model averaging
│   ├── tier_engine.py           # Tiers 0-9 + decay
│   ├── regime_engine.py         # Interpreta regime
│   ├── entropy_engine.py        # Entropy Score
│   ├── safe_mode.py             # Safe Mode guard
│   ├── cache_manager.py         # Redis fingerprint cache
│   ├── confidence_tracker.py    # Model credibility decay
│   └── drift_detector.py        # Model drift detection
│
├── prompts/                     # HARDCODED — nunca muda em runtime
│   ├── trend.prompt             # v1.2
│   ├── momentum.prompt          # v1.1
│   ├── regime.prompt            # v1.3
│   ├── reversal.prompt          # v1.1
│   ├── news.prompt              # v1.0
│   └── sentiment.prompt         # v1.2
│
├── workers/
│   ├── base_worker.py           # Abstract + retry + timeout + fallback
│   ├── trend_worker.py
│   ├── momentum_worker.py
│   ├── regime_worker.py
│   ├── reversal_worker.py
│   ├── news_worker.py
│   └── sentiment_worker.py
│
├── providers/
│   ├── base_provider.py         # Interface comum async
│   ├── openai_provider.py       # GPT-4o, GPT-4o-mini
│   ├── anthropic_provider.py    # Claude Sonnet
│   ├── gemini_provider.py       # Gemini 2.0
│   ├── qwen_provider.py         # via OpenRouter
│   ├── deepseek_provider.py     # via OpenRouter
│   └── router.py                # Roteamento por worker + tier
│
├── validators/
│   ├── pipeline.py              # Orquestra validações
│   ├── json_validator.py        # JSON válido
│   ├── schema_validator.py      # Campos obrigatórios
│   ├── range_validator.py       # Valores 0-100
│   ├── coherence_validator.py   # Contradições internas
│   └── anomaly_detector.py      # Outliers estatísticos
│
├── normalizers/
│   ├── score_normalizer.py
│   ├── bucketizer.py
│   └── quantizer.py             # Reduz ruído float
│
├── models/
│   ├── schemas.py               # PandoraSignal dataclass
│   ├── enums.py                 # Regimes, estados, tiers
│   └── signals.py               # Tipos de output
│
├── config/
│   ├── model_routing.yaml
│   ├── weights.yaml
│   ├── tiers.yaml
│   ├── limits.yaml
│   └── prompt_registry.py       # Versões dos prompts
│
├── api/
│   ├── main.py                  # FastAPI app
│   └── routes/
│       ├── analyze.py           # POST /analyze
│       ├── health.py            # GET /health
│       └── status.py            # GET /status (drift, safe_mode, etc.)
│
├── hermes/
│   ├── analyzer.py              # Auditor batch principal
│   ├── llm_analyst.py           # Claude para meta-análise
│   ├── report_generator.py
│   └── calibration_suggester.py
│
├── shadow/
│   ├── shadow_executor.py       # Executor paralelo sem risco
│   └── shadow_database.py
│
├── replay/
│   ├── replay_engine.py         # Replay tick-by-tick
│   └── replay_report.py
│
└── tests/
    ├── test_workers.py
    ├── test_validators.py
    ├── test_fusion.py
    ├── test_tier_engine.py
    ├── test_entropy.py
    └── fixtures/
        ├── btc_trend_scenario.json
        ├── btc_range_scenario.json
        └── btc_news_event_scenario.json
```

---

## 11. STACK TECNOLÓGICA

```yaml
# Backend Core
Python:        "3.12"
FastAPI:       "0.115"
AsyncIO:       "native"
Pydantic:      "v2"
Redis:         "7.x"
PostgreSQL:    "16"
SQLAlchemy:    "2.0 async"

# LLM APIs
OpenAI:        "gpt-4o, gpt-4o-mini"
Anthropic:     "claude-sonnet-4-5"
Google:        "gemini-2.0-flash"
OpenRouter:    "qwen/qwen-72b, deepseek/deepseek-v3"

# ML Engine
XGBoost:       ">=2.0"
LightGBM:      ">=4.0"
hmmlearn:      ">=0.3"    # Regime detection HMM
filterpy:      ">=1.4"    # Kalman Filter
scikit-learn:  ">=1.4"
ta-lib:        ">=0.4"    # Indicadores técnicos
optuna:        ">=3.0"    # Bayesian optimization

# Data Science
numpy:         ">=1.26"
pandas:        ">=2.0"
scipy:         ">=1.12"   # KS test para drift detection

# Market Data
MetaTrader5:   ">=5.0"    # MT5 Python SDK
ccxt:          ">=4.0"    # Crypto multi-exchange
newsapi-python: ">=0.2"
feedparser:    ">=6.0"    # RSS feeds

# Observability
structlog:     ">=23.0"   # Logs JSON estruturados
prometheus-client: ">=0.19"
grafana:       "latest"   # Dashboard

# Dev / Deploy
Docker:        ">=24"
pytest:        ">=7.0"
pytest-asyncio: ">=0.23"
python-dotenv: ">=1.0"
```

---

## 12. FLUXO PRÁTICO — SIMULAÇÃO BTC

Simulação completa de um ciclo de análise e execução.

```
PASSO 1 — MARKET DATA (14:35:00 UTC)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Symbol: BTCUSDT | TF: 5m | Price: 104,220
EMA Fast Slope: +0.82 | EMA Slow Slope: +0.54
ADX: 31 | ATR: expanding | Volume Delta: 1.6x
Structure: higher_highs | VWAP Distance: +0.45%
Funding Rate: 0.009 | OI Delta: +2.1%
Session: london_ny_overlap | Spread: tight

PASSO 2 — ML ENGINE OUTPUT
━━━━━━━━━━━━━━━━━━━━━━━━━━
Direction: BUY (conf: 0.81)
Regime: TREND (conf: 0.88)
Momentum: 0.82 | Risk Score: 0.31
Ensemble Agreement: 0.91

PASSO 3 — PANDORA — 6 WORKERS ASYNC
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Cache: MISS → chama APIs
Entropy: aligned (12.4) → tier penalty: 0

  TrendWorker (GPT-4o):
  → trend_score: 84, direction: bullish, exhaustion: 18, conf: 81

  MomentumWorker (Qwen-72B):
  → momentum_score: 79, acceleration: 74, decel_risk: 16, conf: 76

  RegimeWorker (Claude Sonnet):
  → regime: TREND, regime_conf: 88, stability: 80

  ReversalWorker (DeepSeek-V3):
  → reversal_risk: 14, fake_breakout: 12, exhaustion_prob: 19, conf: 83

  NewsWorker (Gemini 2.0):
  → macro_bias: risk_on, news_impact: 11, uncertainty: 18, conf: 72

  SentimentWorker (Claude Sonnet):
  → sentiment: 67, state: optimistic, contrarian: 31, conf: 74

PASSO 4 — VALIDATION LAYER
━━━━━━━━━━━━━━━━━━━━━━━━━━
JSON válido: ✓ | Schema completo: ✓
Range [0-100]: ✓ | Coherence: OK (sem penalidade)
Anomaly: OK

PASSO 5 — FUSION ENGINE (Regime = TREND)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Base score (weighted TREND):  89.2
Context modifier (session +5, normal conditions): +5
Entropy penalty (aligned): 0
→ market_quality_score: 81.7

PASSO 6 — TIER ENGINE
━━━━━━━━━━━━━━━━━━━━━
Score 81.7 → Tier 7 (Agressivo)
Decay check: drawdown=0.4%, losses=0, spread=tight → decay=0
Safe Mode: OFF
→ Final tier: 7 | Strategy: TREND_FOLLOW

PASSO 7 — EXECUTOR
━━━━━━━━━━━━━━━━━━
Carrega profile tier_7
ML Direction = BUY ↔ Pandora = bullish ✓ (coerentes)
Lot: 1.5x base | SL: ATR adaptive | TP: runner_expansive
Trailing: intelligent

→ EXECUTA: BUY @ 104,245 | SL: 103,960 | TP1: 104,780

PASSO 8 — GESTÃO DURANTE O TRADE (14:52:00 UTC)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Pandora roda nova análise:
  momentum_score: 87 (subiu) | trend_score: 89 (subiu)
  → novo score: 88.1 → Tier 8

Executor adapta:
  trailing: momentum_based | pyramiding: ativo | TP: expansivo

PASSO 9 — EXAUSTÃO DETECTADA (15:08:00 UTC)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ReversalWorker: reversal_risk: 61, exhaustion_prob: 73
  → score cai para 58.3 → Tier 4

Executor entra em modo defensivo:
  trailing: aperta | pyramiding: bloqueia | cooldown: aumenta

PASSO 10 — SAÍDA
━━━━━━━━━━━━━━━━
Trailing stop atingido @ 105,120
Profit: +1.84% | Duration: 43min

PASSO 11 — LOG + HERMES (offline, pós-sessão)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Hermes detecta: ReversalWorker funcionou bem nesta sessão
Sugestão: aumentar peso reversal_risk em 0.02 durante TREND tardio
```

---

## 13. FASES DE IMPLEMENTAÇÃO

### FASE 1 — Pandora MVP (Semanas 1–6)

```
Workers:     TrendWorker + MomentumWorker + RegimeWorker
Modelos:     GPT-4o (primário) + Qwen-72B (fallback)
Validação:   JSON + Schema + Range
Cache:       Redis fingerprint básico
Fusion:      Pesos fixos (sem regime dinâmico ainda)
Tiers:       0–5 apenas
Safe Mode:   Sim (desde o início)
API:         POST /analyze endpoint
Integração:  ML Engine existente
Testes:      3 fixtures de cenário (trend, range, news)
```

### FASE 2 — Pandora Completa (Semanas 7–12)

```
Workers:     +ReversalWorker +NewsWorker +SentimentWorker
Modelos:     5 modelos completos com roteamento por tier
Validação:   +Coherence Validator +Anomaly Detector
Cache:       Fingerprint expandido (inclui market state)
Fusion:      Regime weights dinâmicos + context modifiers
Tiers:       0–9 completos + decay automático
Entropy:     Entropy Score ativo
Drift:       Model Drift Detector (KS test)
Prompts:     Version snapshot por trade
```

### FASE 3 — Sistemas Avançados (Semanas 13–18)

```
Confidence:  Tracker de credibilidade por modelo
Shadow:      Shadow Mode paralelo ativo
Hermes:      Auditor batch com Claude
Replay:      Replay Engine tick-by-tick
Dashboard:   Grafana com métricas Prometheus
Testes:      Chaos testing + stress testing de APIs
```

---

## 14. PROMPT FINAL PARA O AGENTE CLAUDE NO ANTIGRAVITY

Use este prompt para iniciar a codificação da Pandora no Antigravity:

```
Crie uma aplicação Python profissional chamada PANDORA — um Motor Determinístico
de Inferência Contextual para trading quantitativo híbrido.

OBJETIVO:
Pandora transforma APIs de LLMs em sensores probabilísticos controlados.
Ela não executa trades, não toma decisões operacionais e não improvisa.
Produz exclusivamente scores contextuais em formato JSON para um executor externo.

PRINCÍPIOS ABSOLUTOS:
- Nenhum LLM executa trades ou sugere BUY/SELL
- Todos os prompts são hardcoded e versionados
- Todos os outputs são JSON com schema fixo
- Temperatura sempre 0.0 ou no máximo 0.1
- Workers são completamente isolados entre si
- O executor externo é soberano

ARQUITETURA PRINCIPAL:

1. WORKERS (6 especializados, async, isolados):
   TrendWorker, MomentumWorker, RegimeWorker,
   ReversalWorker, NewsWorker, SentimentWorker

2. PROVIDERS (5 modelos com roteamento por tier):
   OpenAI (GPT-4o), Anthropic (Claude Sonnet),
   Google (Gemini 2.0), Qwen-72B e DeepSeek-V3 via OpenRouter
   - Tier 0-3: só fallback
   - Tier 4-6: primário
   - Tier 7-9: primário + validador silencioso

3. VALIDATION PIPELINE (em ordem):
   JSON válido → Schema completo → Range [0-100] →
   Coherence Validator (penaliza contradições) → Anomaly Detector

4. CACHE INTELIGENTE (Redis):
   Fingerprint = features técnicas quantizadas + market state
   (session, spread_state, regime, macro_bias)

5. ENTROPY ENGINE:
   Mede divergência entre workers
   Estados: unanimous, aligned, mixed, divergent, chaotic
   Chaotic → penalidade máxima de tier

6. SAFE MODE:
   Ativa automaticamente em:
   - API error rate > 30%
   - Entropy caótica
   - News impact > 85
   - Daily drawdown > 2.5%
   - Consecutive losses >= 5
   - Notícia de alto impacto em < 10 minutos
   Em Safe Mode: cap máximo tier 3, sem pyramiding, lote reduzido

7. FUSION ENGINE:
   Pesos dinâmicos por regime (TREND, RANGE, NEWS_EVENT, etc.)
   + Context modifiers independentes de LLM
   + Entropy penalty

8. TIER ENGINE (0-9):
   Cada tier define: lot_multiplier, max_positions, cooldown_sec,
   confirmation, sl_mode, tp_mode, trailing_mode, pyramiding,
   reentry_allowed, max_risk_per_trade_pct
   + Decay automático por drawdown/losses/spread/news

9. MODEL DRIFT DETECTOR:
   Kolmogorov-Smirnov test para detectar mudanças silenciosas
   de distribuição por modelo/worker

10. PROMPT VERSION SNAPSHOT:
    Cada PandoraSignal salva as versões dos 6 prompts usados

11. SHADOW MODE:
    Executor paralelo que simula sem executar para testes

SAÍDA PRINCIPAL (PandoraSignal):
JSON completo incluindo: scores dos 6 workers, fusion score,
entropy score, tier, tier_after_decay, tier_after_safe,
safe_mode_active, strategy_mode, context operacional,
prompt_versions, models_used, signal_id, latency_ms

ESTRUTURA DE PASTAS:
core/ prompts/ workers/ providers/ validators/ normalizers/
models/ config/ api/ hermes/ shadow/ replay/ tests/

STACK:
Python 3.12, FastAPI, AsyncIO, Redis, PostgreSQL, Pydantic v2,
structlog (logs JSON), pytest-asyncio

CONFIGURAÇÃO:
Todos os pesos, limites e perfis em YAML (config/)
Prompts em arquivos .prompt (prompts/)
Secrets em .env

REQUISITOS NÃO-FUNCIONAIS:
- Timeout de 2.5s por chamada LLM
- Retry máximo de 2 tentativas antes do fallback
- Latência alvo < 1000ms para o PandoraSignal completo
- Logs JSON estruturados em todas as operações
- Cobertura de testes > 80%
- Sem acoplamento entre workers
- Código modular, tipado (type hints completos), comentado

Comece pela estrutura de pastas, depois implemente na ordem:
base_worker → providers → workers → validators →
cache_manager → entropy_engine → safe_mode →
fusion_engine → tier_engine → orchestrator → API
```

---

*PANDORA Trading System — Blueprint v2.1*
*"Não deixe o analista pegar o volante."*
