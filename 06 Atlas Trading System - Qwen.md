# ATLAS TRADING SYSTEM
## Blueprint Definitivo — Sistema Autônomo de Trading 24/7
### Versão 1.0 — Documento de Codificação para IDE com Code Agent

---

## VISÃO GERAL

**ATLAS** (Autonomous Trading & Learning Adaptive System) é a fusão definitiva dos melhores componentes dos sistemas HERMES e PANDORA, eliminando suas fraquezas e criando um sistema institucional de trading algorítmico.

### Filosofia Central
```
"Inteligência contextual determinística + Execução matemática inviolável + Aprendizado offline supervisionado"
```

**ATLAS não é:**
- Um chatbot trader
- Um agente autônomo que improvisa
- Um sistema que depende de LLMs para decisões críticas

**ATLAS é:**
- Um motor determinístico de inferência contextual
- Uma máquina de execução com limites invioláveis
- Um sistema que aprende offline com supervisão humana

---

## ARQUITETURA FINAL — 6 COMPONENTES

```
┌─────────────────────────────────────────────────────────────────────┐
│                     ATLAS META-LEARNING ENGINE                      │
│              (Offline — Analisa, Sugere, Nunca Opera)               │
│    RAG Dual ChromaDB · Loss Autopsy · Hardcoded Rules · Shadow      │
└────────────────────────────────┬────────────────────────────────────┘
                                 │ sugestões (aprovação humana)
                                 ▼
┌──────────────────┐    ┌─────────────────┐    ┌──────────────────┐
│ RUST COLLECTOR   │    │   ML ENGINE     │    │ PANDORA IA BOX   │
│ (systemd)        │    │   (Docker)      │    │   (Docker)       │
│                  │    │                 │    │                  │
│ • WebSockets     │    │ • 100+ features │    │ • 6 Workers      │
│ • 12 Oráculos    │    │ • Ensemble      │    │ • 5 Modelos LLM  │
│ • Microestrutura │    │ • Regime 8 est. │    │ • Prompts fixos  │
│ • VPIN           │    │ • Volume Profile│    │ • Validation     │
│ • Session State  │    │ • Sentiment     │    │ • Entropy Score  │
└────────┬─────────┘    └────────┬────────┘    └────────┬─────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 ▼
                    ┌────────────────────────┐
                    │   FUSION + TIER ENGINE │
                    │   (Python — Docker)    │
                    │                        │
                    │ • Pesos por Regime     │
                    │ • 10 Tiers + Decay     │
                    │ • Safe Mode Guard      │
                    │ • Strategy Selector    │
                    └────────────┬───────────┘
                                 │ AtlasSignal (JSON)
                                 ▼
                    ┌────────────────────────┐
                    │    RUST EXECUTOR       │
                    │    (systemd)           │
                    │                        │
                    │ • Safety State Machine │
                    │ • 15 Validações        │
                    │ • Oracle Sanity        │
                    │ • Partial Entry        │
                    │ • Trailing Adaptativo  │
                    │ • Hard Limits          │
                    │ • Shadow Trading       │
                    └────────────┬───────────┘
                                 │ Bybit API (<10ms)
                                 ▼
                          ┌──────────────┐
                          │   BYBIT      │
                          │ Perpetuals   │
                          └──────────────┘
```

---

## POR QUE NÃO USAR HERMES AGENT COMO GESTOR ONLINE

### O Problema Identificado
O Hermes Agent é excelente como assistente pessoal, mas como gestor de trading online:
- **Introduz variabilidade** em decisões que devem ser determinísticas
- **Latência de LLM** (2-3s) é incompatível com execução de alta frequência
- **Comportamento emergente** pode levar a decisões imprevisíveis
- **Custo de API** para análise contínua é proibitivo
- **Dificuldade de auditoria** de decisões de LLM

### A Solução ATLAS
Substituir o Hermes Agent online por:
1. **ATLAS Meta-Learning Engine** (offline, batch, supervisionado)
2. **Hardcoded Rules Engine** (regras derivadas de padrões reais)
3. **Shadow Mode** (testa mudanças antes de aplicar)

---

## COMPONENTE 1 — RUST COLLECTOR

**Responsabilidade:** Coleta ultra-rápida de todos os dados de mercado e oráculos.

### Tecnologias
- Rust + Tokio (async runtime)
- gRPC server (tonic)
- WebSocket clients
- Redis Streams
- TimescaleDB writer

### Tasks Independentes (tokio::spawn)
```rust
// WebSockets
binance_ws: OHLCV + aggTrades + depth20@100ms
bybit_ws: Funding + OI + Liquidações

// Oráculos HTTP (cada um é uma task independente)
pyth: 3s (SDK pyth-sdk) — ORÁCULO PRIMÁRIO
chainlink: 30s (alloy-rs) — BACKUP + CROSS-CHECK
deribit: 5min (P/C ratio + IV + max pain)
coinglass: 5min (funding multi-exchange + L/S)
fear_greed: 1h (alternative.me)
macro_data: 1h (Yahoo Finance + Glassnode + CryptoQuant)
etf_flows: 4h (Alpha Vantage IBIT+FBTC)
whale_alert: 15min (transações >$1M)
news: 15min (CryptoPanic + CoinDesk RSS + Reddit)
economic_calendar: 4h (ForexFactory + datas fixas)

// Microestrutura
vpin: 5s (bucket_size por ativo)
aggressor: 5s (janela 30s)
book_delta: 5s (velocity)
absorption: 5s

// Métricas derivadas
conflict_score: 30s
session_state: 60s
funding_countdown: 60s
movement_energy: 5s
```

### Saídas
- **Redis Streams:** `hermes:market_data`, `hermes:microstructure:{sym}`
- **Redis Hashes:** `hermes:oracle_snapshot`, `hermes:session_state`, `hermes:economic_calendar`
- **gRPC Server:** serve dados ao ML Engine
- **TimescaleDB:** persistência histórica

### Resiliência
- Falha em uma task não derruba o processo
- Re conexão automática com backoff exponencial
- Fallback de oráculos (Pyth offline → Chainlink assume)

---

## COMPONENTE 2 — ML ENGINE (Python)

**Responsabilidade:** Cérebro matemático — calcula 100+ features, detecta regime, produz probabilidades.

### Stack
- Python 3.12 + FastAPI
- Polars + DuckDB (features)
- LightGBM + XGBoost + RandomForest (ensemble)
- hmmlearn (8 regimes)
- ta-lib (indicadores técnicos)
- VADER (sentiment offline)

### Features (100+)
```python
# Tendência (25+)
EMA 9/21/50/200, ADX, Ichimoku, Donchian, slopes

# Volatilidade (15+)
ATR multi-TF, Bollinger, variância rolling

# Momentum (20+)
RSI, MACD, Estocástico, ROC, MFI, CCI

# Volume & Fluxo (15+)
VWAP, OBV, Volume Profile (POC, VA), Delta

# Microestrutura (8+)
VPIN, Aggressor, Book delta, Absorption

# Correlações (8+)
BTC-ETH 1h/4h, ETH/BTC slope, SOL beta, DXY/SPY

# CEX (10+)
Funding, OI delta, L/S ratio, Taker buy

# On-chain (6+)
NUPL, Exchange Netflow, SOPR, Reserve

# Sentimento (7+)
Fear&Greed, news_impact_score, ETF flows

# Derivativos (4+)
Deribit P/C, IV 30d, Max Pain

# Energia do Movimento
movement_energy = atr_percentual_rank_20 * volume_ratio_atual_vs_media_20
# > 0.70: movimento vivo → entrar
# < 0.30: exaustão → evitar
```

### 8 Regimes com Guardrails
```python
REGIMES = {
    "trending_up_strong":    {"max_leverage": 8,  "max_size": 2.0%, "allow": true},
    "trending_down_strong":  {"max_leverage": 8,  "max_size": 2.0%, "allow": true},
    "ranging_low_vol":       {"max_leverage": 3,  "max_size": 1.0%, "allow": true},
    "ranging_high_vol":      {"max_leverage": 2,  "max_size": 0.8%, "allow": true},
    "risk_on":               {"max_leverage": 6,  "max_size": 1.5%, "allow": true},
    "risk_off":              {"max_leverage": 2,  "max_size": 1.0%, "allow": true},
    "volatile":              {"max_leverage": 0,  "max_size": 0%,   "allow": false},
    "systemic_risk":         {"max_leverage": 0,  "max_size": 0%,   "allow": false},
}
```

### Volume Profile
```python
class VolumeProfileCalculator:
    def calculate(self, symbol: str, db_conn) -> VolumeProfileResult:
        # Query DuckDB: velas M5 dos últimos 2 dias
        # Criar buckets de preço com largura de 0.1%
        # Para cada bucket: somar volume negociado
        # POC = bucket com maior volume total
        # Value Area = conjunto de buckets que somam 70% do volume total
        
        return VolumeProfileResult(
            poc_price=...,
            poc_strength=...,
            value_area_high=...,
            value_area_low=...,
            inside_value_area=...,
            breakout_from_va=...,
            poc_entry_quality=...  # "near_poc_breakout" | "poc_support" | "inside_va_no_edge" | "poc_resistance"
        )
```

### Sentiment Scorer Interno
```python
class NewsSentimentScorer:
    # VADER offline (<5ms) + keyword scoring
    # Haiku apenas para eventos de alto impacto (impact > 0.7)
    # Sem framework externo — 5-10x mais barato
    
    BULLISH_KEYWORDS = ["ETF", "institutional", "BlackRock", "accumulation", "halving", "adoption"]
    BEARISH_KEYWORDS = ["hack", "exploit", "SEC", "ban", "crash", "FUD", "liquidation"]
```

### Saída: TimeSeal (JSON Canônico)
```python
@dataclass
class TimeSeal:
    # 11 blocos, 90+ campos
    oracle_snapshot: OracleSnapshot
    ml_output: MLOutput
    volume_profile: VolumeProfile
    microstructure: Microstructure
    cex_specific: CEXSpecific
    correlation_context: CorrelationContext
    macro_context: MacroContext
    deribit_context: DeribitContext
    agents_analysis: AgentsAnalysis  # preenchido pela Pandora
    rag_context: RAGContext          # preenchido pelo Meta-Learning
    hermes_decision: HermesDecision  # preenchido pela Pandora
    
    # Métodos
    def to_redis_dict(self) -> dict
    def to_pandora_context(self) -> dict  # sem ml_briefing — independência
    def to_executor_subset(self) -> dict  # apenas o que o Executor precisa
```

### Backpressure LIFO
```python
signal_queue: asyncio.Queue = asyncio.Queue(maxsize=1)

async def on_new_candle(symbol: str, timeframe: str):
    if not signal_queue.empty():
        try:
            signal_queue.get_nowait()  # descarta sinal antigo
        except asyncio.QueueEmpty:
            pass
    await signal_queue.put({"symbol": symbol, "timeframe": timeframe, "ts_ns": time.time_ns()})
```

---

## COMPONENTE 3 — PANDORA IA BOX

**Responsabilidade:** Motor determinístico de inferência contextual — transforma APIs de LLM em sensores probabilísticos controlados.

### Princípios Absolutos
- **LLMs nunca executam trades**
- **LLMs nunca calculam indicadores** (Python calcula RSI, ATR, EMA)
- **LLMs nunca definem lote** (domínio do Executor)
- **Todos os prompts são hardcoded e versionados**
- **Temperature sempre 0.0 (máximo 0.1)**
- **Timeout 2.5s por chamada**
- **Workers completamente isolados**
- **Validation pipeline rigorosa**

### 6 Workers Especializados

| Worker | Função | Modelo Principal | Fallback |
|--------|--------|------------------|----------|
| TrendWorker | Força e direção estrutural | GPT-4o | Qwen-72B |
| MomentumWorker | Aceleração e desaceleração | Qwen-72B | DeepSeek-V3 |
| RegimeWorker | Classificação de regime | Claude Sonnet | GPT-4o |
| ReversalWorker | Risco de reversão/exaustão | DeepSeek-V3 | Qwen-72B |
| NewsWorker | Impacto macro e notícias | Gemini 2.0 | GPT-4o |
| SentimentWorker | Sentimento de mercado | Claude Sonnet | Gemini 2.0 |

### Roteamento por Tier
```python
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

### Estrutura de Prompts (4 Camadas Fixas)
```python
# CAMADA 1: IDENTIDADE
Você é [NOME-DO-WORKER], um classificador especializado em [FUNÇÃO].
Sua única função é [FUNÇÃO ESPECÍFICA].
Você não sabe sobre trades, saldos ou outros módulos do sistema.

# CAMADA 2: PROIBIÇÕES ABSOLUTAS
NUNCA sugira BUY, SELL ou qualquer ação de mercado.
NUNCA inclua texto, explicações ou comentários fora do JSON.
NUNCA invente dados. Use somente o que foi fornecido no input.
NUNCA retorne valores fora dos ranges especificados.
NUNCA altere o schema de output.

# CAMADA 3: FEW-SHOT PERMANENTES (3 exemplos fixos)
EXEMPLO A — Cenário bullish forte:
INPUT: {...}
OUTPUT: {...}

EXEMPLO B — Cenário neutro:
INPUT: {...}
OUTPUT: {...}

EXEMPLO C — Cenário bearish:
INPUT: {...}
OUTPUT: {...}

# CAMADA 4: SCHEMA OBRIGATÓRIO
Responda APENAS com JSON válido neste formato exato:
{ ... schema fixo ... }
```

### Exemplo: TrendWorker Prompt
```python
# prompts/trend.prompt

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
INPUT: {"adx":38, "ema_fast_slope":0.91, "ema_slow_slope":0.54, "structure":"higher_highs", "distance_vwap":0.8}
OUTPUT: {"trend_score":89, "direction":"bullish", "exhaustion":11, "confidence":86}

EXEMPLO B — Lateralização sem direção:
INPUT: {"adx":14, "ema_fast_slope":0.08, "ema_slow_slope":0.06, "structure":"choppy", "distance_vwap":0.1}
OUTPUT: {"trend_score":21, "direction":"neutral", "exhaustion":68, "confidence":71}

EXEMPLO C — Tendência bearish com exaustão:
INPUT: {"adx":29, "ema_fast_slope":-0.61, "ema_slow_slope":-0.38, "structure":"lower_lows", "distance_vwap":-0.9}
OUTPUT: {"trend_score":74, "direction":"bearish", "exhaustion":58, "confidence":78}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{"trend_score":0-100, "direction":"bullish|bearish|neutral", "exhaustion":0-100, "confidence":0-100}
```

### Validation Pipeline (5 Camadas)
```python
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
        
        # 4. Coherence — detecta contradições internas (penaliza, não descarta)
        data = self.coherence_validator.validate(data, worker)
        
        # 5. Anomaly — detecta outliers estatísticos
        data = self.anomaly_detector.check(data, worker)
        
        return data
```

### Coherence Validator
```python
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
    ],
    # ... mais regras
}
```

### Cache Inteligente com Fingerprint
```python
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
            "session": context.get("session", "unknown"),
            "spread": context.get("spread_state", "normal"),
            "regime": context.get("detected_regime", "UNKNOWN"),
            "macro_bias": context.get("macro_bias", "neutral"),
        }
        
        payload = {"features": q_features, "market_state": market_state}
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
```

### Entropy Score
```python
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
        
        # Entropy de confiança (desvio padrão)
        conf_std = float(np.std(confidence_scores))
        
        # Score final de entropy (0=sistema unânime, 100=caótico)
        entropy_score = min(100, conf_std * 0.4 + dir_std * 100 * 0.6)
        
        return {
            "entropy_score": round(entropy_score, 1),
            "entropy_state": self._classify(entropy_score),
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

### Safe Mode
```python
SAFE_MODE_CONDITIONS = {
    "api_error_rate":        {"threshold": 0.30, "penalty": "SAFE"},   # >30% erro nas APIs
    "consensus_divergence":  {"threshold": 0.40, "penalty": "SAFE"},   # workers muito discordantes
    "entropy_score":         {"threshold": 65,    "penalty": "SAFE"},   # entropy caótica
    "news_impact":           {"threshold": 85,    "penalty": "SAFE"},   # notícia extrema
    "daily_drawdown":        {"threshold": 2.5,   "penalty": "SAFE"},   # drawdown alto
    "consecutive_losses":     {"threshold": 5,     "penalty": "SAFE"},   # muitos losses seguidos
    "upcoming_high_impact":  {"threshold": 10,    "penalty": "SAFE"},   # notícia em <10min
    "spread_multiplier":     {"threshold": 3.0,   "penalty": "SAFE"},   # spread 3x normal
}

class SafeModeGuard:
    def apply(self, tier: int) -> int:
        """Em Safe Mode, cap máximo é tier 3."""
        return min(tier, 3)
```

### Model Drift Detector
```python
class ModelDriftDetector:
    """
    Compara a distribuição atual dos scores de um modelo
    com a distribuição histórica (baseline).
    Alerta quando a deriva é estatisticamente significativa.
    """
    
    def check_drift(self, model: str, worker: str, recent_window: int = 20) -> dict:
        # Teste Kolmogorov-Smirnov — detecta mudança de distribuição
        ks_stat, p_value = stats.ks_2samp(recent, baseline)
        drift_detected = p_value < 0.05  # 95% confiança
        
        return {
            "drift_detected": drift_detected,
            "model": model,
            "worker": worker,
            "ks_statistic": round(ks_stat, 4),
            "p_value": round(p_value, 4),
        }
```

### Saída: PandoraSignal
```python
@dataclass
class PandoraSignal:
    signal_id: str
    timestamp: datetime
    symbol: str
    timeframe: str
    
    # Versões dos prompts usados (CRÍTICO para reprodutibilidade)
    prompt_versions: dict  # {"trend": "v1.2", "momentum": "v1.1", ...}
    
    # Scores dos 6 workers
    workers: dict
    
    # Fusion
    market_quality_score: float
    fusion_regime_used: str
    entropy_score: float
    entropy_state: str
    
    # Tier
    tier: int
    tier_after_decay: int
    tier_after_safe: int  # tier final após Safe Mode guard
    decay_applied: int
    safe_mode_active: bool
    strategy_mode: str
    
    # Contexto operacional
    context: dict
    
    # Meta
    cache_hit: bool
    latency_ms: int
    models_used: list[str]
    pandora_version: str  # "2.1"
```

---

## COMPONENTE 4 — FUSION + TIER ENGINE

**Responsabilidade:** Pondera sinais por regime, aplica modificadores contextuais, calcula tier final.

### Fusion Engine — Pesos Dinâmicos por Regime
```python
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

CONTEXT_MODIFIERS = {
    # Bônus
    "london_ny_overlap":      +5,    # melhor janela de liquidez
    "high_ensemble_agree":    +4,    # ensemble_agreement > 0.85
    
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
        "market_quality_score": round(final_score, 2),
        "base_score": round(base_score, 2),
        "context_modifier": modifier,
        "entropy_penalty": entropy_penalty,
        "fusion_regime_used": regime,
    }
```

### Tier Engine — 10 Tiers Completos
```python
SCORE_TO_TIER = [
    (20, 0), (30, 1), (40, 2), (50, 3), (60, 4),
    (70, 5), (80, 6), (88, 7), (94, 8), (101, 9),
]

def calculate_tier(score: float) -> int:
    for threshold, tier in SCORE_TO_TIER:
        if score < threshold:
            return tier
    return 9
```

### Perfis Completos dos Tiers
```yaml
# config/tiers.yaml

tier_0:
  description: "BLOQUEADO — condições proibidas"
  lot_multiplier: 0.0
  max_positions: 0
  max_risk_per_trade_pct: 0.0
  pyramiding: false
  cooldown_sec: 600
  sl_mode: "none"
  tp_mode: "none"
  trailing: false
  hedge_allowed: false

tier_1:
  description: "Micro Exploração — sinal muito fraco"
  lot_multiplier: 0.15
  max_positions: 1
  max_risk_per_trade_pct: 0.10
  pyramiding: false
  cooldown_sec: 480
  sl_mode: "fixed_tight"
  tp_mode: "conservative_fixed"
  trailing: false
  hedge_allowed: true

tier_2:
  description: "Conservador"
  lot_multiplier: 0.30
  max_positions: 1
  max_risk_per_trade_pct: 0.20
  pyramiding: false
  cooldown_sec: 360
  sl_mode: "fixed_normal"
  tp_mode: "conservative"
  trailing: false
  hedge_allowed: true

tier_3:
  description: "Leve"
  lot_multiplier: 0.50
  max_positions: 2
  max_risk_per_trade_pct: 0.30
  pyramiding: false
  cooldown_sec: 240
  sl_mode: "atr_tight"
  tp_mode: "partial_conservative"
  trailing: false
  hedge_allowed: false

tier_4:
  description: "Normal"
  lot_multiplier: 0.75
  max_positions: 2
  max_risk_per_trade_pct: 0.35
  pyramiding: false
  cooldown_sec: 180
  sl_mode: "atr_normal"
  tp_mode: "partial_balanced"
  trailing: true
  trailing_mode: "fixed"
  hedge_allowed: false

tier_5:
  description: "Moderado"
  lot_multiplier: 1.0
  max_positions: 3
  max_risk_per_trade_pct: 0.40
  pyramiding: false
  cooldown_sec: 120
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
  sl_mode: "dynamic_adaptive"
  tp_mode: "max_runner"
  trailing: true
  trailing_mode: "momentum_based"
  reentry_allowed: true
  reentry_max: 5
  hedge_allowed: false
```

### Tier Decay Automático
```python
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

### Strategy Mode Selector
```python
def select_strategy_mode(regime: str, direction: str, tier: int, signals: dict) -> str:
    """
    Seleciona o modo operacional baseado em regime + direção + tier.
    """
    if tier <= 1:
        return "OBSERVATION"  # só observa, entrada mínima
    
    regime_modes = {
        "TREND":           "TREND_FOLLOW",
        "RANGE":           "MEAN_REVERSION",
        "HIGH_VOLATILITY": "DEFENSIVE",
        "LOW_VOLUME":      "SCALP",
        "NEWS_EVENT":      "DEFENSIVE",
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

## COMPONENTE 5 — RUST EXECUTOR

**Responsabilidade:** Safety State Machine — execução segura, validações rigorosas, gestão autônoma de posições.

### Safety State Machine
```rust
pub enum SafetyState {
    Normal,        // Hermes online, operação completa
    TacticalMode,  // Heartbeat ausente >60s, scalps conservadores
    FailsafeMode,  // Heartbeat ausente >300s, apenas manter posições
    PanicMode,     // Bybit ou Redis offline, cancelar tudo
}

pub struct SafetyStateMachine {
    current_state: SafetyState,
    tactical_threshold_s: u64,   // 60s
    failsafe_threshold_s:  u64,  // 300s
    last_pandora_seen_ms: u64,
}

impl SafetyStateMachine {
    pub fn is_trading_allowed(&self) -> bool {
        !matches!(self.current_state, SafetyState::PanicMode | SafetyState::FailsafeMode)
    }
    
    pub fn requires_high_confidence(&self) -> bool {
        self.current_state == SafetyState::TacticalMode
    }
}
```

### 15 Validações Sequenciais
```rust
pub async fn validate_order(signal: &AtlasSignal, bybit_price: f64, state_machine: &SafetyStateMachine, redis: &mut Redis, config: &Config) -> ValidationResult {
    
    // 1. Safety State OK?
    if !state_machine.is_trading_allowed() {
        return reject("safety_state", format!("{:?}", state_machine.current_state));
    }
    if state_machine.requires_high_confidence() && signal.confidence < 0.85 {
        return reject("tactical_mode", format!("conf {:.2} < 0.85", signal.confidence));
    }
    
    // 2. Sinal não stale?
    let age_ms = current_time_ms() - signal.generated_at_ms;
    let max_age = match signal.timeframe.as_str() {
        "15m" => 200,
        "30m" | "1h" => 2000,
        _ => 10000
    };
    if age_ms > max_age {
        return reject("staleness", format!("{}ms", age_ms));
    }
    
    // 3. Regime permite trading?
    let regime = read_regime_guardrails(redis, &config.defaults).await;
    if !regime.allow_trading {
        return reject("regime", regime.regime.clone());
    }
    
    // 4. Pyth sanity OK? (alerta não bloqueia)
    let pyth = read_pyth_oracle(redis, &signal.symbol).await;
    if let Some(p) = pyth {
        if ((bybit_price - p.price) / bybit_price).abs() * 100.0 > config.pyth_alert_pct {
            publish_alert(redis, "PYTH_DEVIATION_HIGH").await;
        }
    }
    
    // 5. Chainlink sanity OK? (bloqueia se > 1.0%)
    if let Some(c) = read_chainlink_oracle(redis, &signal.symbol).await {
        if ((bybit_price - c.price) / bybit_price).abs() * 100.0 > config.chainlink_block_pct {
            return reject("oracle_chainlink", "deviation > 1.0%");
        }
    }
    
    // 6. Session não em pausa?
    let session = read_session_state(redis).await;
    if session.pause_active {
        return reject("session_pause", session.pause_reason.unwrap_or_default());
    }
    
    // 7. Economic calendar OK?
    if read_economic_calendar(redis).await.current_risk_level == "high" {
        return reject("economic_calendar", "high impact event <2h");
    }
    
    // 8. Funding timing OK?
    if read_funding_timing(redis).await.risk_level == "high" {
        return reject("funding_timing", "reset <30min extremo");
    }
    
    // 9. Daily drawdown OK?
    if get_daily_drawdown(redis).await >= config.max_daily_drawdown_pct {
        return reject("daily_drawdown", "limite atingido");
    }
    
    // 10. Exposure ajustada OK?
    let adj_exposure = calculate_corr_adjusted_exposure(redis, signal).await;
    let mut adj_size = signal.position_size_pct;
    if adj_exposure + adj_size > regime.max_total_exposure_pct {
        adj_size = (regime.max_total_exposure_pct - adj_exposure).max(0.0);
        if adj_size < 0.1 {
            return reject("exposure", "esgotada");
        }
    }
    
    // 11. Position size OK?
    adj_size = adj_size.min(regime.max_position_size_pct);
    
    // 12. Leverage OK?
    let adj_leverage = signal.leverage.min(regime.max_leverage);
    
    // 13. RR ratio OK?
    if signal.rr_ratio < config.min_rr_ratio {
        return reject("rr_ratio", "< 2.0");
    }
    
    // 14. Stop Loss presente?
    // (aplicar default conservador se ausente, não bloquear)
    
    // 15. Hardcoded rules OK?
    let rules = check_hardcoded_rules(redis, signal).await;
    if !rules.approved {
        return reject("hardcoded_rules", rules.rule_triggered.unwrap_or_default());
    }
    
    ValidationResult {
        approved: true,
        adjusted_leverage: adj_leverage,
        adjusted_size_pct: adj_size,
        rejection_reason: None,
        rejection_layer: None
    }
}
```

### Partial Entry (2 Tranches)
```rust
pub async fn process_signal(signal: &AtlasSignal, validated: &ValidationResult, bybit: &BybitClient, redis: &mut Redis, db: &DbPool) -> Result<TradeRecord> {
    
    bybit.set_leverage(&signal.symbol, validated.adjusted_leverage).await?;
    
    let tranche1_size = if signal.tranche_split {
        validated.adjusted_size_pct * 0.60
    } else {
        validated.adjusted_size_pct
    };
    
    let order_type = if signal.urgency_level == "high" { "Market" } else { "PostOnly" };
    
    let order = bybit.place_order(PlaceOrderRequest {
        symbol: signal.symbol.clone(),
        side: signal.side.clone(),
        order_type,
        qty: size_to_qty(tranche1_size, signal.entry_price, validated.adjusted_leverage),
        price: Some(signal.entry_price),
        stop_loss: Some(signal.stop_loss),
        take_profit: Some(signal.take_profit),
    }).await?;
    
    let trade = TradeRecord::new(&signal, &validated, &order);
    db.insert_trade(&trade).await?;
    
    // Spawn Tranche 2 se habilitado
    if signal.tranche_split {
        let t2_size = validated.adjusted_size_pct * 0.40;
        let t2_price = match signal.side.as_str() {
            "BUY" => signal.entry_price * (1.0 - signal.tranche_2_trigger_pct / 100.0),
            _     => signal.entry_price * (1.0 + signal.tranche_2_trigger_pct / 100.0),
        };
        tokio::spawn(handle_tranche_2(trade.trade_id, signal.clone(), t2_size, t2_price, signal.entry_price, bybit.clone()));
    }
    
    // Spawn monitor de posição
    tokio::spawn(monitor_position(trade.clone(), signal.clone(), bybit.clone()));
    
    // Spawn shadow trade
    tokio::spawn(execute_shadow_trade(signal.clone(), trade.trade_id, redis.clone(), db.clone()));
    
    Ok(trade)
}
```

### Tranche 2 Handler
```rust
pub async fn handle_tranche_2(trade_id: Uuid, signal: AtlasSignal, t2_size: f64, t2_price: f64, entry_price: f64, bybit: BybitClient) {
    let deadline = chrono::Utc::now() + chrono::Duration::minutes(30);
    
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        
        // Verifica se prazo expirou
        if chrono::Utc::now() > deadline {
            // Entrar a mercado
            let order = bybit.place_order(PlaceOrderRequest {
                symbol: signal.symbol.clone(),
                side: signal.side.clone(),
                order_type: "Market",
                qty: size_to_qty(t2_size, entry_price, signal.leverage),
                price: None,
                stop_loss: Some(signal.stop_loss),
                take_profit: Some(signal.take_profit),
            }).await;
            
            if let Ok(_) = order {
                log::info!("Tranche 2 executada a mercado (timeout)");
            }
            break;
        }
        
        // Verifica se posição principal foi fechada (SL)
        if let Ok(trade) = db.get_trade(trade_id).await {
            if trade.status == "closed" {
                log::info!("Tranche 2 cancelada (posição principal fechada)");
                break;
            }
        }
        
        // Verifica se preço subiu >0.8% sem pullback
        if let Ok(current_price) = bybit.get_price(&signal.symbol).await {
            let price_movement = match signal.side.as_str() {
                "BUY" => (current_price - entry_price) / entry_price,
                _ => (entry_price - current_price) / entry_price,
            };
            
            if price_movement > 0.008 {
                // Entrar a mercado
                let order = bybit.place_order(PlaceOrderRequest {
                    symbol: signal.symbol.clone(),
                    side: signal.side.clone(),
                    order_type: "Market",
                    qty: size_to_qty(t2_size, current_price, signal.leverage),
                    price: None,
                    stop_loss: Some(signal.stop_loss),
                    take_profit: Some(signal.take_profit),
                }).await;
                
                if let Ok(_) = order {
                    log::info!("Tranche 2 executada a mercado (preço subiu >0.8%)");
                }
                break;
            }
        }
    }
}
```

### Trailing Stop Adaptativo
```rust
pub async fn monitor_position(trade: TradeRecord, signal: AtlasSignal, bybit: BybitClient) {
    let breakeven_price = match signal.side.as_str() {
        "BUY" => trade.entry_price + (trade.entry_price - trade.stop_loss),
        _ => trade.entry_price - (trade.stop_loss - trade.entry_price),
    };
    
    let mut current_sl = trade.stop_loss;
    let mut breakeven_activated = false;
    
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        
        // Verifica time-exit
        let hours_open = (chrono::Utc::now() - trade.opened_at).num_hours();
        let max_hours = match signal.timeframe.as_str() {
            "15m" => 8,
            "1h" => 24,
            "4h" => 36,
            _ => 24,
        };
        
        if hours_open >= max_hours {
            // Fechar a mercado
            let _ = bybit.close_position(&trade.symbol, &trade.side).await;
            log::info!("Time-exit atingido: {} horas", hours_open);
            break;
        }
        
        // Busca preço atual
        let current_price = match bybit.get_price(&trade.symbol).await {
            Ok(p) => p,
            Err(_) => continue,
        };
        
        // Breakeven: quando price >= breakeven_price -> mover SL para entry
        if !breakeven_activated {
            let should_activate = match signal.side.as_str() {
                "BUY" => current_price >= breakeven_price,
                _ => current_price <= breakeven_price,
            };
            
            if should_activate {
                current_sl = trade.entry_price;
                let _ = bybit.update_stop_loss(&trade.symbol, &trade.side, current_sl).await;
                breakeven_activated = true;
                log::info!("Breakeven ativado");
            }
        }
        
        // Trailing (pos breakeven): trail_dist = (current - entry).abs() * 0.33
        if breakeven_activated {
            let trail_dist = (current_price - trade.entry_price).abs() * 0.33;
            let new_sl = match signal.side.as_str() {
                "BUY" => current_price - trail_dist,
                _ => current_price + trail_dist,
            };
            
            let should_update = match signal.side.as_str() {
                "BUY" => new_sl > current_sl,
                _ => new_sl < current_sl,
            };
            
            if should_update {
                current_sl = new_sl;
                let _ = bybit.update_stop_loss(&trade.symbol, &trade.side, current_sl).await;
                log::info!("Trailing stop atualizado: {:.2}", current_sl);
            }
        }
        
        // Verifica se posição foi fechada
        if let Ok(trade_status) = db.get_trade_status(trade.trade_id).await {
            if trade_status == "closed" {
                break;
            }
        }
    }
}
```

### Shadow Paper Trading
```rust
pub async fn execute_shadow(signal: &AtlasSignal, live_trade_id: Uuid, db: &DbPool) {
    let shadow = ShadowTrade {
        signal_id: signal.signal_id.clone(),
        live_trade_id,
        symbol: signal.symbol.clone(),
        side: signal.side.clone(),
        entry_price: signal.entry_price,  // preço do sinal, não de execução real
        stop_loss: signal.stop_loss,
        take_profit: signal.take_profit,
        size_pct: signal.position_size_pct,
        opened_at: chrono::Utc::now(),
        status: "open".to_string(),
    };
    
    db.insert_shadow_trade(&shadow).await.ok();
}

pub async fn monitor_shadow_positions(db: &DbPool, bybit: &BybitClient) {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        
        for shadow in db.get_open_shadow_trades().await.unwrap_or_default() {
            if let Ok(price) = bybit.get_price(&shadow.symbol).await {
                let hit_tp = matches!(shadow.side.as_str(), "BUY" if price >= shadow.take_profit)
                          || matches!(shadow.side.as_str(), "SELL" if price <= shadow.take_profit);
                let hit_sl = matches!(shadow.side.as_str(), "BUY" if price <= shadow.stop_loss)
                          || matches!(shadow.side.as_str(), "SELL" if price >= shadow.stop_loss);
                
                if hit_tp || hit_sl {
                    let reason = if hit_tp { "tp_hit" } else { "sl_hit" };
                    let pnl = calculate_pnl(&shadow, price);
                    db.close_shadow_trade(&shadow.id, price, pnl, reason).await.ok();
                }
            }
        }
    }
}
```

---

## COMPONENTE 6 — ATLAS META-LEARNING ENGINE

**Responsabilidade:** Substitui o Hermes Agent online — analisa padrões offline, sugere ajustes, nunca opera.

### Por que não usar Hermes Agent?
- **Variabilidade:** LLMs introduzem aleatoriedade em decisões que devem ser determinísticas
- **Latência:** 2-3s por análise é incompatível com execução de alta frequência
- **Custo:** API calls contínuas são proibitivas
- **Auditabilidade:** Difícil rastrear decisões de LLM

### Arquitetura do Meta-Learning
```python
class AtlasMetaLearningEngine:
    """
    Processo batch que roda offline (a cada 4-6 horas).
    Analisa padrões, sugere ajustes, nunca opera em tempo real.
    """
    
    def __init__(self, db: DbPool, chroma_client: ChromaClient, redis: Redis):
        self.db = db
        self.trade_memory = chroma_client.get_or_create_collection("atlas_trade_memory")
        self.loss_autopsy = chroma_client.get_or_create_collection("atlas_loss_autopsy")
        self.redis = redis
    
    async def run_analysis_cycle(self):
        """Roda a cada 4-6 horas"""
        
        # 1. Carrega trades recentes
        recent_trades = await self.db.fetch_recent_trades(days=7)
        
        # 2. Performa autopsia em losses
        for trade in recent_trades:
            if trade.status == "closed" and trade.pnl_pct < 0:
                await self.perform_autopsy(trade)
        
        # 3. Analisa padrões de autopsia
        patterns = await self.analyze_autopsy_patterns()
        
        # 4. Sugere novas hardcoded rules
        await self.propose_hardcoded_rules(patterns)
        
        # 5. Analisa performance por sessão/regime
        session_analysis = await self.analyze_session_performance()
        
        # 6. Gera relatório para aprovação humana
        report = self.generate_report(patterns, session_analysis)
        await self.send_telegram_report(report)
```

### Loss Autopsy Programática (7 Flags)
```python
class LossAutopsyEngine:
    """
    7 verificações programáticas. SEM LLM. Execução <100ms.
    """
    
    async def perform_autopsy(self, trade: TradeRecord, signal: AtlasSignal) -> LossAutopsy:
        flags = []
        
        # P1: Polymarket divergia?
        if ((signal.side == "BUY" and signal.polymarket_bear_prob > 0.60) or
            (signal.side == "SELL" and signal.polymarket_bull_prob > 0.60)):
            flags.append("polymarket_diverged")
        
        # P2: CircuitBreaker próximo?
        if signal.circuit_breaker_failure_count >= 2:
            flags.append("circuit_breaker_warning")
        
        # P3: Funding extremo no mesmo sentido?
        if ((signal.side == "BUY" and signal.funding_rate > 0.005) or
            (signal.side == "SELL" and signal.funding_rate < -0.005)):
            flags.append("funding_against_position")
        
        # P4: Drift score alto?
        if signal.drift_score > 0.50:
            flags.append("high_drift_at_entry")
        
        # P5: VPIN alto?
        if signal.order_flow_toxicity_vpin > 0.60:
            flags.append("high_vpin_at_entry")
        
        # P6: Deribit P/C divergia?
        if signal.side == "BUY" and signal.deribit_put_call_ratio > 2.0:
            flags.append("deribit_institutional_hedge")
        
        # P7: Conflict Score alto?
        if signal.conflict_score > 0.30:
            flags.append("high_conflict_score")
        
        # Salva no ChromaDB
        document = f"[{signal.regime.upper()}] LOSS {signal.symbol} {signal.timeframe} flags={flags}"
        metadata = {
            "symbol": signal.symbol,
            "regime": signal.regime,
            "side": signal.side,
            "pnl_pct": trade.pnl_pct,
            "warning_flags": flags,
            "vpin_at_entry": signal.order_flow_toxicity_vpin,
            "drift_score_at_entry": signal.drift_score,
            "deribit_pc_ratio": signal.deribit_put_call_ratio,
            "btc_eth_corr_at_entry": signal.btc_eth_corr_4h,
            "conflict_score": signal.conflict_score,
            "movement_energy_at_entry": signal.movement_energy,
            "poc_entry_quality": signal.poc_entry_quality,
            "timestamp": trade.closed_at.isoformat()
        }
        
        self.loss_autopsy.add(
            documents=[document],
            metadatas=[metadata],
            ids=[str(trade.trade_id)]
        )
        
        return LossAutopsy(
            trade_id=trade.trade_id,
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
            poc_entry_quality=signal.poc_entry_quality
        )
```

### Hardcoded Rules Engine
```python
class HardcodedRulesEngine:
    """
    Deriva regras de padrões de autopsia com alta acurácia.
    Regras são aplicadas automaticamente pelo Rust Executor.
    """
    
    async def analyze_pattern(self, autopsy: LossAutopsy):
        """
        Verifica se padrão atinge threshold: acurácia >= 78% E amostra >= 20
        """
        patterns = await self.db.get_autopsy_patterns(
            symbol=autopsy.symbol,
            regime=autopsy.ml_regime,
            min_occurrences=20
        )
        
        for pattern in patterns:
            if pattern.accuracy >= 0.78 and not await self._rule_exists(pattern):
                await self._propose_rule_via_telegram(pattern)
    
    async def approve_rule(self, rule_name: str, condition: dict):
        """Chamado quando operador aprova via Telegram"""
        await self.db.create_hardcoded_rule(rule_name, condition)
        await self.redis.hset("atlas:hardcoded_rules", rule_name, json.dumps(condition))
        log.info(f"Regra {rule_name} aprovada e ativada")
    
    async def check(self, signal: AtlasSignal) -> HardcodedRuleResult:
        """Verifica se sinal viola alguma regra ativa"""
        rules = await self._load_active_rules()
        
        for rule in rules:
            if self._matches(signal, rule):
                return HardcodedRuleResult(blocked=True, rule_name=rule.rule_name)
        
        return HardcodedRuleResult(blocked=False)
```

### RAG com Dual ChromaDB
```python
class AtlasRAGManager:
    """
    Dual RAG: trade_memory (trades similares) + loss_autopsy (padrões de falha)
    """
    
    async def query_similar_trades(self, symbol: str, timeframe: str, regime: str, max_age_days: int = 90) -> RAGContext:
        """Busca trades históricos similares ao cenário atual"""
        import math
        
        where = {
            "$and": [
                {"symbol": {"$eq": symbol}},
                {"regime": {"$eq": regime}}
            ]
        }
        
        results = self.trade_memory.query(
            query_texts=[f"[{regime.upper()}] {symbol} {timeframe}"],
            n_results=10,
            where=where
        )
        
        scored = []
        for i, doc in enumerate(results["documents"][0]):
            meta = results["metadatas"][0][i]
            sim = 1 - results["distances"][0][i]
            days_old = (datetime.now() - datetime.fromisoformat(meta["timestamp"])).days
            
            if days_old > max_age_days:
                continue
            
            # Temporal decay: half-life 30 dias
            temporal_weight = math.exp(-days_old / 30)
            scored.append((sim * temporal_weight, doc, meta))
        
        top5 = sorted(scored, key=lambda x: -x[0])[:5]
        
        return self._build_rag_context(top5)
    
    async def save_trade(self, trade: TradeRecord, signal: AtlasSignal):
        """Salva trade no RAG com prefixo de regime para busca contextual"""
        result_str = "WIN" if trade.pnl_pct > 0 else "LOSS"
        document = f"[{signal.regime.upper()}] Trade {signal.side} {signal.symbol} {signal.timeframe} {result_str} pnl={trade.pnl_pct:.2f}%"
        
        metadata = {
            "symbol": signal.symbol,
            "regime": signal.regime,
            "side": signal.side,
            "pnl_pct": trade.pnl_pct,
            "close_reason": trade.close_reason,
            "timestamp": trade.closed_at.isoformat()
        }
        
        self.trade_memory.add(
            documents=[document],
            metadatas=[metadata],
            ids=[str(trade.trade_id)]
        )
```

### Shadow Mode para Testes
```python
class ShadowModeTester:
    """
    Testa novos parâmetros em paralelo com o sistema real.
    Nunca executa ordens reais.
    """
    
    def __init__(self, shadow_config: dict):
        self.test_weights = shadow_config.get("test_weights", {})
        self.test_prompts = shadow_config.get("test_prompts", {})
        self.test_tier_decay = shadow_config.get("test_tier_decay", {})
    
    async def run_parallel(self, signal: AtlasSignal, real_order: ExecutionOrder | None):
        """
        Recebe o mesmo sinal do executor real e calcula o que TERIA feito
        com os novos parâmetros em teste.
        """
        # Cria versão shadow do sinal com novos pesos/prompts
        shadow_signal = await self._apply_shadow_params(signal)
        shadow_order = self.shadow_processor.process(shadow_signal)
        
        # Salva comparação
        await self.db.save_comparison({
            "signal_id": signal.signal_id,
            "real_tier": real_order.tier if real_order else 0,
            "shadow_tier": shadow_order.tier if shadow_order else 0,
            "real_action": real_order.action if real_order else "NONE",
            "shadow_action": shadow_order.action if shadow_order else "NONE",
            "timestamp": signal.timestamp,
        })
```

---

## USO INTELIGENTE DE NOTÍCIAS E EVENTOS

### O Problema dos Sistemas Conservadores
Muitos sistemas simplesmente **pausam** quando há notícias de alto impacto. Isso é **medo**, não inteligência.

### A Solução ATLAS: Análise Contextual de Notícias

#### News Worker (Pandora)
```python
# prompts/news.prompt

# ── IDENTIDADE ──────────────────────────────────────────────────
Você é NEWS-ANALYST v1.0, analisador de impacto macroeconômico.
Sua função: avaliar risco contextual de notícias e eventos macro.
Você transforma caos informacional em estrutura de risco.

# ── PROIBIÇÕES ABSOLUTAS ────────────────────────────────────────
NUNCA sugira operações. NUNCA explique. Retorne SOMENTE JSON.
Penalize eventos de alto impacto. Seja conservador com incerteza.

# ── FEW-SHOT PERMANENTES ────────────────────────────────────────
EXEMPLO A — Ambiente risk-on calmo:
INPUT: {"headlines":["equity markets stable", "fed holds rates"], "upcoming_events":[], "vix_state":"low"}
OUTPUT: {"macro_bias":"risk_on", "news_impact":12, "uncertainty":15, "confidence":82}

EXEMPLO B — Evento de alto impacto ativo:
INPUT: {"headlines":["CPI above expectations", "fed emergency statement"], "upcoming_events":["FOMC in 30min"], "vix_state":"high"}
OUTPUT: {"macro_bias":"risk_off", "news_impact":91, "uncertainty":87, "confidence":76}

EXEMPLO C — Notícia favorável ao posicionamento:
INPUT: {"headlines":["BlackRock ETF sees record inflows", "institutional adoption accelerating"], "upcoming_events":[], "current_position":"BUY"}
OUTPUT: {"macro_bias":"risk_on", "news_impact":78, "uncertainty":22, "confidence":88, "position_alignment":"favorable"}

# ── SCHEMA OBRIGATÓRIO ──────────────────────────────────────────
{
  "macro_bias":"risk_on|risk_off|neutral",
  "news_impact":0-100,
  "uncertainty":0-100,
  "confidence":0-100,
  "position_alignment":"favorable|unfavorable|neutral"
}
```

#### Lógica de Decisão Inteligente
```python
def evaluate_news_impact(signal: AtlasSignal, news_analysis: dict) -> NewsDecision:
    """
    Não apenas pausa — analisa se notícia é favorável ou desfavorável.
    """
    news_impact = news_analysis["news_impact"]
    position_alignment = news_analysis.get("position_alignment", "neutral")
    
    # Notícia de baixo impacto — ignora
    if news_impact < 30:
        return NewsDecision(action="CONTINUE", confidence_modifier=0.0)
    
    # Notícia de médio impacto (30-70)
    if 30 <= news_impact < 70:
        if position_alignment == "favorable":
            # Notícia apoia nosso posicionamento — aumenta confiança
            return NewsDecision(action="CONTINUE", confidence_modifier=+0.05)
        elif position_alignment == "unfavorable":
            # Notícia contradiz nosso posicionamento — reduz confiança
            return NewsDecision(action="CONTINUE", confidence_modifier=-0.08)
        else:
            # Neutro — continua normalmente
            return NewsDecision(action="CONTINUE", confidence_modifier=0.0)
    
    # Notícia de alto impacto (70-85)
    if 70 <= news_impact < 85:
        if position_alignment == "favorable":
            # Notícia forte a favor — pode aumentar exposição
            return NewsDecision(action="INCREASE_CONFIDENCE", confidence_modifier=+0.10)
        elif position_alignment == "unfavorable":
            # Notícia forte contra — reduz exposição ou hedge
            return NewsDecision(action="REDUCE_EXPOSURE", confidence_modifier=-0.15)
        else:
            # Incerteza alta — reduz agressividade
            return NewsDecision(action="REDUCE_AGGRESSIVENESS", confidence_modifier=-0.10)
    
    # Notícia extrema (85+) — pausa seletiva
    if news_impact >= 85:
        # Pausa apenas se não temos posicionamento claro
        if position_alignment == "neutral":
            return NewsDecision(action="PAUSE", reason="Extreme uncertainty")
        elif position_alignment == "favorable":
            # Mantém posição mas aperta trailing
            return NewsDecision(action="TIGHTEN_TRAILING", confidence_modifier=0.0)
        else:
            # Fecha posição ou hedge
            return NewsDecision(action="CLOSE_OR_HEDGE", reason="Strong contradiction")
```

#### Economic Calendar com Pausas Seletivas
```python
ECONOMIC_EVENTS = {
    "FOMC": {"impact": "extreme", "pause_before_min": 120, "pause_after_min": 60},
    "CPI": {"impact": "high", "pause_before_min": 60, "pause_after_min": 30},
    "NFP": {"impact": "high", "pause_before_min": 60, "pause_after_min": 30},
    "GDP": {"impact": "medium", "pause_before_min": 30, "pause_after_min": 15},
    "ECB": {"impact": "high", "pause_before_min": 60, "pause_after_min": 30},
}

class EconomicCalendarManager:
    def should_pause(self, symbol: str, timeframe: str) -> PauseDecision:
        """
        Pausa seletiva — só eventos críticos.
        Timeframes maiores (H1, H4) são menos afetados.
        """
        next_event = self.get_next_event()
        
        if next_event is None:
            return PauseDecision(should_pause=False)
        
        minutes_to_event = (next_event.datetime - datetime.now()).total_seconds() / 60
        event_config = ECONOMIC_EVENTS.get(next_event.name, {"impact": "low"})
        
        # Timeframes maiores toleram eventos próximos
        timeframe_multiplier = {
            "15m": 1.0,
            "30m": 0.8,
            "1h": 0.5,
            "4h": 0.3,
        }.get(timeframe, 1.0)
        
        pause_before = event_config["pause_before_min"] * timeframe_multiplier
        
        if minutes_to_event < pause_before:
            return PauseDecision(
                should_pause=True,
                reason=f"{next_event.name} em {minutes_to_event:.0f}min",
                resume_after_min=event_config["pause_after_min"]
            )
        
        return PauseDecision(should_pause=False)
```

---

## GESTÃO DE CAPITAL INTELIGENTE

### Tier Engine Adaptativo por Regime
```python
def calculate_position_size(tier: int, regime: str, account_balance: float, sl_distance_pips: float) -> float:
    """
    Tamanho de posição adapta-se ao tier E ao regime de mercado.
    """
    # Risco base do tier
    base_risk_pct = TIER_RISK[tier]
    
    # Ajuste por regime
    regime_multiplier = {
        "trending_up_strong": 1.0,
        "trending_down_strong": 1.0,
        "ranging_low_vol": 0.6,      # Reduz em ranges calmos
        "ranging_high_vol": 0.5,     # Reduz mais em ranges voláteis
        "risk_on": 0.9,
        "risk_off": 0.7,
        "volatile": 0.3,             # Reduz muito em volatilidade
        "systemic_risk": 0.0,        # Bloqueia
    }.get(regime, 0.5)
    
    # Risco final
    adjusted_risk_pct = base_risk_pct * regime_multiplier
    
    # Calcula lote baseado em risco e distância do SL
    risk_amount = account_balance * (adjusted_risk_pct / 100)
    pip_value = account.pip_value_per_lot(symbol)
    lot_size = risk_amount / (sl_distance_pips * pip_value)
    
    return round(lot_size, 2)
```

### Pyramiding Inteligente
```python
class PyramidingEngine:
    """
    Adiciona posições apenas quando mercado confirma direção com scores crescentes.
    """
    
    def should_pyramid(self, pos: OpenPosition, new_signal: AtlasSignal, tier_profile: dict) -> PyramidDecision:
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
        if new_signal.workers["deceleration_risk"] > 45:
            return PyramidDecision(allowed=False, reason="MOMENTUM_DECELERATING")
        
        # Reversão iminente bloqueia pyramiding
        if new_signal.workers["reversal_risk"] > 40:
            return PyramidDecision(allowed=False, reason="REVERSAL_RISK_TOO_HIGH")
        
        # Exaustão bloqueia pyramiding
        if new_signal.workers["exhaustion_probability"] > 50:
            return PyramidDecision(allowed=False, reason="EXHAUSTION_DETECTED")
        
        # Score tem que ser igual ou maior que a entrada original
        current_score = new_signal.fusion["market_quality_score"]
        if current_score < pos.entry_score * 0.90:
            return PyramidDecision(allowed=False, reason="SCORE_DEGRADED")
        
        # Pyramiding: lote reduzido (50% do original)
        pyramid_lot = round(pos.original_lot * 0.50, 2)
        
        return PyramidDecision(
            allowed=True,
            lot=pyramid_lot,
            reason="CONDITIONS_CONFIRMED",
            pyramid_number=pos.pyramid_count + 1,
        )
```

### Cooldown Engine
```python
class CooldownEngine:
    """
    Impede entradas em sequência rápida.
    Cooldown varia por tier, resultado do trade anterior e contexto.
    """
    
    def is_in_cooldown(self, symbol: str, tier: int, tier_profile: dict, last_trade: TradeRecord | None, context: dict) -> CooldownStatus:
        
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

### Hedge Engine (Defensivo)
```python
class HedgeEngine:
    """
    Abre posição oposta como proteção em situações específicas.
    Hedge é uma ferramenta defensiva, nunca especulativa.
    Disponível apenas em tiers 1–3 (perfis conservadores).
    """
    
    def should_hedge(self, pos: OpenPosition, new_signal: AtlasSignal, tier_profile: dict) -> HedgeDecision:
        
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

---

## RESILIÊNCIA E DEGRADAÇÃO GRACIOSA

### Fallback de Oráculos
```python
ORACLE_FALLBACK = {
    "pyth_offline": {
        "action": "chainlink_assumes_primary",
        "impact": "none"
    },
    "chainlink_offline": {
        "action": "pyth_assumes_primary",
        "impact": "none"
    },
    "both_offline": {
        "action": "bybit_price + alert",
        "impact": "size -50%"
    },
    "polymarket_offline": {
        "action": "no_implicit_sentiment",
        "impact": "size -75%"
    },
    "deribit_offline": {
        "action": "disable_pc_veto",
        "impact": "continues"
    },
    "coinglass_offline": {
        "action": "bybit_funding_only",
        "impact": "continues"
    },
    "news_offline": {
        "action": "news_impact = 0.0",
        "impact": "continues"
    },
}
```

### Safety State Machine
```rust
pub enum SafetyState {
    Normal,        // Pandora online, operação completa
    TacticalMode,  // Heartbeat ausente >60s, scalps conservadores
    FailsafeMode,  // Heartbeat ausente >300s, apenas manter posições
    PanicMode,     // Bybit ou Redis offline, cancelar tudo
}

impl SafetyStateMachine {
    pub async fn update(&mut self, redis: &mut impl AsyncCommands) {
        let heartbeat: Option<String> = redis.get("atlas:heartbeat").await.ok();
        
        match heartbeat {
            Some(_) => {
                self.last_pandora_seen_ms = current_time_ms();
                if self.current_state != SafetyState::Normal {
                    self.transition_to(SafetyState::Normal, redis).await;
                }
            }
            None => {
                let offline_s = (current_time_ms() - self.last_pandora_seen_ms) / 1000;
                let target = if offline_s >= self.failsafe_threshold_s {
                    SafetyState::FailsafeMode
                } else if offline_s >= self.tactical_threshold_s {
                    SafetyState::TacticalMode
                } else {
                    return;
                };
                
                if target != self.current_state {
                    self.transition_to(target, redis).await;
                }
            }
        }
    }
}
```

---

## SESSION AWARENESS E JANELAS DE PAUSA

### Sessões de Mercado
```python
SESSIONS = {
    "asian_pre_open": {"hours_utc": "21:30-00:00", "conf_modifier": +0.03},
    "asian": {"hours_utc": "00:00-08:00", "conf_modifier": +0.05, "sol_size_mult": 0.7},
    "london_open": {"hours_utc": "08:00-10:00", "trending_favorite": True},
    "london_core": {"hours_utc": "10:00-13:00", "normal": True},
    "london_ny_overlap": {"hours_utc": "14:00-17:00", "best_window": True},
    "ny_book_close": {"hours_utc": "17:00-19:00", "size_mult": 0.7},
    "ny_post": {"hours_utc": "19:00-21:30", "conf_modifier": -0.02},
}
```

### Pausas Automáticas
```python
PAUSE_CONDITIONS = {
    "total": [
        # Zero trades
        "Funding reset ±30min (se funding >0.04%)",
        "FOMC: 2h antes + 1h depois",
        "CPI/NFP: 1h antes + 30min depois",
        "Domingo 21:00-23:30 UTC",
    ],
    "partial": [
        # conf +0.05, size -50%
        "Sessão Asiática para SOL",
        "NY Book Close",
        "Domingo 00:00-06:00 UTC",
    ]
}
```

---

## ESTRUTURA DE PASTAS COMPLETA

```
atlas-trading/
│
├── proto/
│   ├── collector_data.proto
│   └── executor_control.proto
│
├── rust_collector/                        (systemd: atlas-collector.service)
│   ├── src/
│   │   ├── main.rs
│   │   ├── config.rs
│   │   ├── websocket/
│   │   │   ├── binance.rs
│   │   │   └── bybit.rs
│   │   ├── oracles/
│   │   │   ├── pyth.rs
│   │   │   ├── chainlink.rs
│   │   │   ├── deribit.rs
│   │   │   ├── coinglass.rs
│   │   │   ├── fear_greed.rs
│   │   │   ├── macro_data.rs
│   │   │   ├── etf_flows.rs
│   │   │   ├── whale_alert.rs
│   │   │   └── news.rs
│   │   ├── microstructure/
│   │   │   ├── vpin.rs
│   │   │   ├── aggressor.rs
│   │   │   ├── book_delta.rs
│   │   │   └── absorption.rs
│   │   ├── metrics/
│   │   │   ├── conflict_score.rs
│   │   │   ├── conviction_index.rs
│   │   │   ├── session_state.rs
│   │   │   └── movement_energy.rs
│   │   ├── economic_calendar.rs
│   │   ├── alerts/
│   │   │   └── degradation.rs
│   │   ├── grpc_server.rs
│   │   └── db_writer.rs
│   ├── proto/
│   ├── build.rs
│   └── Cargo.toml
│
├── rust_executor/                         (systemd: atlas-executor.service)
│   ├── src/
│   │   ├── main.rs
│   │   ├── config.rs
│   │   ├── state_machine/
│   │   │   ├── safety_states.rs
│   │   │   └── heartbeat_monitor.rs
│   │   ├── validation/
│   │   │   ├── pipeline.rs
│   │   │   ├── oracle_check.rs
│   │   │   ├── regime_guardrails.rs
│   │   │   ├── hardcoded_rules.rs
│   │   │   ├── session_check.rs
│   │   │   ├── funding_check.rs
│   │   │   └── exposure_check.rs
│   │   ├── order/
│   │   │   ├── manager.rs
│   │   │   ├── partial_entry.rs
│   │   │   ├── trailing_stop.rs
│   │   │   └── time_exit.rs
│   │   ├── signal/
│   │   │   └── receiver.rs
│   │   ├── tactical/
│   │   │   └── scalper.rs
│   │   ├── shadow/
│   │   │   └── paper_trading.rs
│   │   ├── shared_memory/
│   │   │   └── state_reader.rs
│   │   └── grpc_client.rs
│   ├── proto/
│   ├── build.rs
│   └── Cargo.toml
│
├── ml_engine/
│   ├── cex_intelligence/
│   │   ├── models/
│   │   │   └── timeseal.py
│   │   └── config.py
│   ├── nexus/
│   │   ├── feature_builder.py
│   │   ├── regime_classifier.py
│   │   ├── ensemble.py
│   │   ├── correlation_tracker.py
│   │   ├── correlation_modifier.py
│   │   ├── volume_profile.py
│   │   ├── sentiment_scorer.py
│   │   ├── deribit_features.py
│   │   ├── macro_features.py
│   │   ├── circuit_breaker.py
│   │   ├── drift_detector.py
│   │   ├── confidence_decay.py
│   │   └── liquidity_scorer.py
│   ├── training/
│   │   └── trainer.py
│   ├── grpc_client.py
│   ├── api/
│   │   └── server.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── pandora/                               (IA Box)
│   ├── core/
│   │   ├── orchestrator.py
│   │   ├── cache_manager.py
│   │   ├── entropy_engine.py
│   │   ├── safe_mode.py
│   │   └── drift_detector.py
│   ├── prompts/
│   │   ├── trend.prompt
│   │   ├── momentum.prompt
│   │   ├── regime.prompt
│   │   ├── reversal.prompt
│   │   ├── news.prompt
│   │   └── sentiment.prompt
│   ├── workers/
│   │   ├── base_worker.py
│   │   ├── trend_worker.py
│   │   ├── momentum_worker.py
│   │   ├── regime_worker.py
│   │   ├── reversal_worker.py
│   │   ├── news_worker.py
│   │   └── sentiment_worker.py
│   ├── providers/
│   │   ├── base_provider.py
│   │   ├── openai_provider.py
│   │   ├── anthropic_provider.py
│   │   ├── gemini_provider.py
│   │   ├── qwen_provider.py
│   │   ├── deepseek_provider.py
│   │   └── router.py
│   ├── validators/
│   │   ├── pipeline.py
│   │   ├── json_validator.py
│   │   ├── schema_validator.py
│   │   ├── range_validator.py
│   │   ├── coherence_validator.py
│   │   └── anomaly_detector.py
│   ├── normalizers/
│   │   ├── score_normalizer.py
│   │   └── bucketizer.py
│   ├── models/
│   │   ├── schemas.py
│   │   └── signals.py
│   ├── config/
│   │   ├── model_routing.yaml
│   │   ├── weights.yaml
│   │   └── prompt_registry.py
│   ├── api/
│   │   ├── main.py
│   │   └── routes/
│   ├── requirements.txt
│   └── Dockerfile
│
├── fusion_tier/
│   ├── fusion_engine.py
│   ├── tier_engine.py
│   ├── strategy_selector.py
│   ├── config/
│   │   ├── tiers.yaml
│   │   ├── regime_weights.yaml
│   │   └── strategy_modes.yaml
│   ├── requirements.txt
│   └── Dockerfile
│
├── meta_learning/
│   ├── analyzer.py
│   ├── loss_autopsy.py
│   ├── hardcoded_rules_engine.py
│   ├── rag_manager.py
│   ├── shadow_mode.py
│   ├── report_generator.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── scripts/
│   ├── init_db.sql
│   ├── rag_bootstrap.py
│   ├── install_systemd.sh
│   ├── deploy.sh
│   └── health_check.sh
│
├── grafana/
│   ├── dashboards/
│   │   ├── atlas_main.json
│   │   ├── atlas_autopsy.json
│   │   ├── atlas_session.json
│   │   └── atlas_correlations.json
│   └── datasources/
│       └── timescaledb.yml
│
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## STACK TECNOLÓGICA COMPLETA

### Backend Core
- **Python:** 3.12
- **Rust:** 2021 edition
- **FastAPI:** 0.115
- **AsyncIO:** native
- **Pydantic:** v2
- **Redis:** 7.x (AOF + Sentinel)
- **PostgreSQL:** 16 (TimescaleDB)
- **ChromaDB:** latest

### Rust Dependencies
```toml
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio-tungstenite = { version = "0.23", features = ["native-tls"] }
futures-util = "0.3"
redis = { version = "0.25", features = ["tokio-comp", "streams"] }
reqwest = { version = "0.12", features = ["json"] }
tonic = "0.11"
prost = "0.12"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
anyhow = "1"
chrono = { version = "0.4", features = ["serde"] }
uuid = { version = "1", features = ["v4"] }
tokio-postgres = "0.7"
deadpool-postgres = "0.12"
quick-xml = "0.36"
pyth-sdk = "0.8"
alloy = { version = "0.3", features = ["providers", "contract", "rpc-types"] }
```

### Python Dependencies
```txt
# ML Engine
xgboost>=2.0
lightgbm>=4.0
scikit-learn>=1.4
hmmlearn>=0.3
filterpy>=1.4
ta-lib>=0.4
optuna>=3.0
polars>=0.20
duckdb>=0.9

# LLM APIs
openai>=1.0
anthropic>=0.18
google-generativeai>=0.3

# Data Science
numpy>=1.26
pandas>=2.0
scipy>=1.12

# Market Data
ccxt>=4.0
python-binance>=1.0
newsapi-python>=0.2
feedparser>=6.0

# Sentiment
vaderSentiment>=3.3

# Database
sqlalchemy>=2.0
asyncpg>=0.29
alembic>=1.13

# Observability
structlog>=23.0
prometheus-client>=0.19

# Dev
pytest>=7.0
pytest-asyncio>=0.23
pytest-cov>=4.0
docker>=24
python-dotenv>=1.0
```

### LLM Models
| Worker | Primary | Fallback |
|--------|---------|----------|
| Trend | GPT-4o | Qwen-72B |
| Momentum | Qwen-72B | DeepSeek-V3 |
| Regime | Claude Sonnet | GPT-4o |
| Reversal | DeepSeek-V3 | Qwen-72B |
| News | Gemini 2.0 | GPT-4o |
| Sentiment | Claude Sonnet | Gemini 2.0 |

---

## BANCO DE DADOS — TIMESCALEDB

### Tabelas Principais
```sql
-- OHLCV (hypertable)
CREATE TABLE ohlcv (
    time TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    timeframe VARCHAR(10) NOT NULL,
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume DOUBLE PRECISION,
    PRIMARY KEY (time, symbol, timeframe)
);
SELECT create_hypertable('ohlcv', 'time', chunk_time_interval => INTERVAL '7 days');

-- Trades (hypertable)
CREATE TABLE trades (
    trade_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    signal_id UUID NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    timeframe VARCHAR(10) NOT NULL,
    side VARCHAR(10) NOT NULL,
    entry_price DOUBLE PRECISION NOT NULL,
    exit_price DOUBLE PRECISION,
    stop_loss DOUBLE PRECISION NOT NULL,
    take_profit DOUBLE PRECISION NOT NULL,
    position_size_pct DOUBLE PRECISION NOT NULL,
    leverage INT NOT NULL,
    tier INT NOT NULL,
    strategy_mode VARCHAR(30) NOT NULL,
    regime VARCHAR(30) NOT NULL,
    status VARCHAR(20) DEFAULT 'open',
    opened_at TIMESTAMPTZ DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    pnl_pct DOUBLE PRECISION,
    pnl_usdt DOUBLE PRECISION,
    close_reason VARCHAR(50),
    
    -- Novas colunas ATLAS
    session_at_entry VARCHAR(20),
    movement_energy_at_entry DOUBLE PRECISION,
    poc_entry_quality VARCHAR(30),
    poc_price_at_entry DOUBLE PRECISION,
    inside_value_area_at_entry BOOLEAN DEFAULT FALSE,
    tranche_split BOOLEAN DEFAULT FALSE,
    tranche2_executed BOOLEAN DEFAULT FALSE,
    tranche2_price DOUBLE PRECISION,
    news_impact_at_entry DOUBLE PRECISION,
    deribit_pc_at_entry DOUBLE PRECISION,
    vpin_at_entry DOUBLE PRECISION,
    conflict_score_at_entry DOUBLE PRECISION,
    btc_eth_corr_at_entry DOUBLE PRECISION,
    economic_event_near BOOLEAN DEFAULT FALSE,
    funding_timing_risk VARCHAR(10),
    hardcoded_rules_applied UUID[] DEFAULT '{}',
    shadow_pnl_pct DOUBLE PRECISION,
    autopsy_performed BOOLEAN DEFAULT FALSE,
    rag_trades_used INT DEFAULT 0,
    pandora_reasoning TEXT,
    veto_checks_passed TEXT[] DEFAULT '{}',
    model_version VARCHAR(50)
);
SELECT create_hypertable('trades', 'opened_at');

-- Shadow Trades (hypertable)
CREATE TABLE shadow_trades (
    shadow_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    signal_id UUID NOT NULL,
    live_trade_id UUID REFERENCES trades(trade_id),
    symbol VARCHAR(20) NOT NULL,
    side VARCHAR(10) NOT NULL,
    entry_price DOUBLE PRECISION NOT NULL,
    exit_price DOUBLE PRECISION,
    stop_loss DOUBLE PRECISION NOT NULL,
    take_profit DOUBLE PRECISION NOT NULL,
    position_size_pct DOUBLE PRECISION NOT NULL,
    status VARCHAR(20) DEFAULT 'open',
    opened_at TIMESTAMPTZ DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    pnl_pct DOUBLE PRECISION,
    close_reason VARCHAR(50)
);
SELECT create_hypertable('shadow_trades', 'opened_at');

-- Loss Autopsy
CREATE TABLE loss_autopsy (
    autopsy_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trade_id UUID REFERENCES trades(trade_id),
    symbol VARCHAR(20) NOT NULL,
    timeframe VARCHAR(10) NOT NULL,
    regime VARCHAR(30) NOT NULL,
    warning_flags TEXT[] NOT NULL,
    vpin_at_entry DOUBLE PRECISION,
    drift_score_at_entry DOUBLE PRECISION,
    deribit_pc_ratio DOUBLE PRECISION,
    btc_eth_corr_at_entry DOUBLE PRECISION,
    conflict_score DOUBLE PRECISION,
    movement_energy_at_entry DOUBLE PRECISION,
    poc_entry_quality VARCHAR(30),
    performed_at TIMESTAMPTZ DEFAULT NOW()
);

-- Hardcoded Rules
CREATE TABLE hardcoded_rules (
    rule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rule_name VARCHAR(100) NOT NULL UNIQUE,
    rule_source_flag VARCHAR(50),
    rule_condition_json JSONB,
    accuracy_pct DOUBLE PRECISION,
    sample_size INT,
    active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    approved_by VARCHAR(50),
    applied_count INT DEFAULT 0
);

-- Economic Events
CREATE TABLE economic_events (
    event_id UUID PRIMARY KEY,
    event_name VARCHAR(100),
    datetime_utc TIMESTAMPTZ,
    impact VARCHAR(10)
);

-- Views
CREATE VIEW session_performance_analysis AS
SELECT
    session_at_entry,
    symbol,
    COUNT(*) as total_trades,
    SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END) as wins,
    ROUND(SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END)::NUMERIC / COUNT(*) * 100, 2) as win_rate,
    ROUND(AVG(pnl_pct), 3) as avg_pnl_pct
FROM trades
WHERE status = 'closed'
GROUP BY session_at_entry, symbol;

CREATE VIEW shadow_vs_live AS
SELECT
    DATE_TRUNC('week', t.opened_at) as week,
    COUNT(*) as total_trades,
    ROUND(AVG(t.pnl_pct), 3) as avg_live_pnl,
    ROUND(AVG(s.pnl_pct), 3) as avg_shadow_pnl,
    ROUND(AVG(t.pnl_pct - s.pnl_pct), 3) as slippage_cost
FROM trades t
JOIN shadow_trades s ON t.trade_id = s.live_trade_id
WHERE t.status = 'closed' AND s.status = 'closed'
GROUP BY DATE_TRUNC('week', t.opened_at)
ORDER BY week DESC;

CREATE VIEW loss_autopsy_patterns AS
SELECT
    regime,
    unnest(warning_flags) as flag,
    COUNT(*) as occurrences,
    ROUND(AVG(ABS(trades.pnl_pct)), 3) as avg_loss_pct
FROM loss_autopsy
JOIN trades ON loss_autopsy.trade_id = trades.trade_id
GROUP BY regime, unnest(warning_flags)
HAVING COUNT(*) >= 10
ORDER BY occurrences DESC;
```

---

## COMUNICAÇÃO — REDIS STREAMS E HASHES

### Redis Keys
```python
REDIS_KEYS = {
    # Streams (dados de alta frequência)
    "atlas:market_data": "Collector → ML (TTL 30s)",
    "atlas:microstructure:{sym}": "Collector → ML + Pandora (TTL 10s)",
    "atlas:news_raw": "Collector → ML (TTL 2h)",
    "atlas:ml_signals": "ML → Pandora (TTL 5min)",
    "atlas:signals": "Pandora → Executor (TTL 5min)",
    "atlas:trade_results": "Executor → Meta-Learning (TTL 24h)",
    "atlas:alerts": "Qualquer → Telegram (TTL 1h)",
    "atlas:shadow_trades": "Executor → Análise (TTL 7d)",
    
    # Hashes (estado atual)
    "atlas:oracle_snapshot": "Collector → ML + Executor (TTL 10s)",
    "atlas:news_scores": "ML → Pandora (TTL 15min)",
    "atlas:volume_profile": "ML → Pandora (TTL 5min)",
    "atlas:regime_guardrails": "ML → Executor (TTL 15min)",
    "atlas:hardcoded_rules": "Meta-Learning → Executor (TTL 1h)",
    "atlas:session_state": "Collector → Todos (TTL 1min)",
    "atlas:economic_calendar": "Collector → Pandora + Executor (TTL 4h)",
    "atlas:funding_timing": "Collector → Executor (TTL 1min)",
    
    # Heartbeat
    "atlas:heartbeat": "Pandora → Executor (SET TTL 60s)",
    
    # Controle
    "atlas:emergency": "Operador → Executor (PUB/SUB)",
}
```

### Configuração Redis
```bash
# redis.conf
appendonly yes
appendfsync everysec
maxmemory 4gb
maxmemory-policy allkeys-lru
```

---

## FASES DE IMPLEMENTAÇÃO

### FASE 1 — Base Funcional (Semanas 1-6)
**Objetivo:** Sistema mínimo viável em paper trading

**Componentes:**
- ✅ Rust Collector básico (Binance + Bybit WebSockets)
- ✅ ML Engine com 3 modelos (LightGBM + XGBoost + RandomForest)
- ✅ 3 Workers Pandora (Trend, Momentum, Regime)
- ✅ 2 modelos LLM (GPT-4o + Qwen-72B fallback)
- ✅ Validation pipeline básica (JSON + Schema + Range)
- ✅ Fusion Engine com pesos fixos
- ✅ Tier Engine: Tiers 0-5
- ✅ Rust Executor: Safety State + 15 validações
- ✅ Partial Entry (2 tranches)
- ✅ Trailing Stop básico
- ✅ TimescaleDB para logs
- ✅ Testes unitários

**Meta:** 50+ trades em paper trading, win rate >50%

### FASE 2 — Sistema Completo (Semanas 7-12)
**Objetivo:** Todos os componentes integrados

**Componentes:**
- ✅ 6 Workers Pandora completos
- ✅ 5 modelos LLM com roteamento por tier
- ✅ Coherence Validator + Anomaly Detector
- ✅ Cache fingerprint com market state
- ✅ Entropy Engine ativo
- ✅ Safe Mode com 8 condições
- ✅ Fusion Engine com regime weights dinâmicos + context modifiers
- ✅ Tier Engine: Tiers 0-9 + decay automático
- ✅ Trailing Engine completo (4 modos)
- ✅ Position Manager completo
- ✅ Pyramiding Engine
- ✅ Hedge Engine
- ✅ Model Drift Detector
- ✅ Prompt Version Snapshot
- ✅ Volume Profile com POC
- ✅ Sentiment Scorer interno
- ✅ Oráculos completos (Pyth, Chainlink, Deribit, Coinglass, etc.)
- ✅ Grafana dashboard básico

**Meta:** 200+ trades em paper trading, Sharpe >1.0

### FASE 3 — Meta-Learning e Otimização (Semanas 13-18)
**Objetivo:** Sistema auto-otimizante com supervisão

**Componentes:**
- ✅ Meta-Learning Engine completo
- ✅ Loss Autopsy programática (7 flags)
- ✅ Hardcoded Rules Engine
- ✅ RAG Dual ChromaDB
- ✅ RAG Bootstrap script
- ✅ Shadow Mode paralelo ativo
- ✅ Confidence Tracker (credibilidade por modelo)
- ✅ Replay Engine tick-by-tick
- ✅ Session Awareness completo
- ✅ Economic Calendar com pausas seletivas
- ✅ News Worker com análise contextual
- ✅ Dashboard completo com métricas por worker, tier, regime
- ✅ Cobertura de testes >80%

**Meta:** 500+ trades em paper trading, Sharpe >1.3, Profit Factor >1.5

### FASE 4 — Produção (Semanas 19-24)
**Objetivo:** Deploy em conta real com capital pequeno

**Componentes:**
- ✅ Deploy em VPS (8 vCPU, 32GB RAM, 200GB NVMe)
- ✅ Conta real com $500-$1000
- ✅ Size máximo 0.5% nas primeiras 2 semanas
- ✅ Monitoramento 24/7 com alertas Telegram
- ✅ Revisão semanal de performance
- ✅ Ajustes manuais via Shadow Mode

**Meta:** 100+ trades live, Sharpe >1.2, Max Drawdown <15%

---

## CONFIGURAÇÃO DE VARIÁVEIS (.env)

```bash
# EXCHANGE
BYBIT_API_KEY=sua_chave
BYBIT_API_SECRET=seu_secret
BYBIT_TESTNET=true            # SEMPRE true para começar
BINANCE_API_KEY=chave         # apenas dados de mercado
BINANCE_API_SECRET=secret

# ORÁCULOS DE PREÇO
PYTH_ATLAS_URL=https://hermes.pyth.network
ALCHEMY_RPC_URL=https://eth-mainnet.g.alchemy.com/v2/sua_key
CHAINLINK_ALERT_PCT=0.5       # alerta, não bloqueia
CHAINLINK_BLOCK_PCT=1.0       # bloqueia execução

# ORÁCULOS DE SENTIMENTO
POLYMARKET_CLOB_URL=https://clob.polymarket.com
POLY_VETO_BEAR_PROB=0.65
POLY_BOOST_BULL_PROB=0.70
DERIBIT_API_URL=https://www.deribit.com/api/v2/public
DERIBIT_PC_VETO=2.5
DERIBIT_PC_WARNING=2.0
COINGLASS_API_URL=https://open-api.coinglass.com/public/v2

# ON-CHAIN E MACRO
GLASSNODE_API_KEY=opcional_gratis
CRYPTOQUANT_API_KEY=opcional_gratis
ALPHA_VANTAGE_API_KEY=gratis_key
WHALE_ALERT_API_KEY=gratis_free_tier
CRYPTOPANIC_API_KEY=gratis_key

# LLM
OPENAI_API_KEY=sua_key
ANTHROPIC_API_KEY=sua_key
GOOGLE_API_KEY=sua_key
OPENROUTER_API_KEY=sua_key
LLM_TEMPERATURE=0.0
LLM_TIMEOUT_MS=2500

# BANCO
DB_PASSWORD=senha_forte
DATABASE_URL=postgresql://atlas:${DB_PASSWORD}@timescaledb:5432/atlasdb
REDIS_URL=redis://redis:6379/0

# GRPC
GRPC_COLLECTOR_PORT=50051
GRPC_EXECUTOR_PORT=50052
GRPC_USE_TLS=false

# ML ENGINE
ML_ENGINE_PORT=8000
ML_MIN_CONFIDENCE=0.65
ML_RETRAIN_INTERVAL_DAYS=14
ML_DRIFT_THRESHOLD=0.70

# PANDORA
PANDORA_PORT=8001
PANDORA_CACHE_TTL_SEC=90
PANDORA_MIN_TIER=60

# GUARDRAILS
GUARDRAILS_DEFAULT_MAX_LEVERAGE=3
GUARDRAILS_DEFAULT_MAX_SIZE_PCT=1.0
GUARDRAILS_DEFAULT_MAX_EXPOSURE_PCT=5.0
MAX_DAILY_DRAWDOWN_PCT=5.0
MIN_RR_RATIO=2.0

# SESSION AWARENESS
SESSION_PAUSE_ASIAN=true
SESSION_PAUSE_FUNDING_RESET=true
SESSION_PAUSE_FOMC=true
SESSION_PAUSE_HIGH_IMPACT_NEWS=true
SESSION_ASIAN_EXTRA_CONF=0.05
SESSION_NY_CLOSE_SIZE_MULT=0.5
SESSION_WEEKLY_CLOSE_PAUSE=true

# TRADING
TRADING_SYMBOLS=BTCUSDT,ETHUSDT
PAPER_TRADING=true
MAX_LEVERAGE=10
PARTIAL_ENTRY_ENABLED=true
PARTIAL_ENTRY_TRANCHE1_PCT=60
PARTIAL_ENTRY_PULLBACK_PCT=0.35
PARTIAL_ENTRY_TIMEOUT_MIN=30
TIME_EXIT_HOURS_M15=8
TIME_EXIT_HOURS_H4=36

# SHADOW TRADING
SHADOW_TRADING_ENABLED=true

# RAG / CHROMADB
CHROMADB_URL=http://chromadb:8000
CHROMA_TEMPORAL_DECAY_HALFLIFE_DAYS=30
CHROMA_MAX_AGE_DAYS=90

# HEARTBEAT
ATLAS_HEARTBEAT_INTERVAL_S=30
ATLAS_TACTICAL_TIMEOUT_S=60
ATLAS_FAILSAFE_TIMEOUT_S=300

# META-LEARNING
META_LEARNING_INTERVAL_HOURS=6
AUTO_APPROVE_RULES=false
MIN_RULE_ACCURACY=0.78
MIN_RULE_SAMPLES=20

# ALERTAS
TELEGRAM_BOT_TOKEN=token
TELEGRAM_CHAT_ID=chat_id
GRAFANA_PASSWORD=senha
```

---

## PROMPTS PARA CODE AGENT (Antigravity/Claude Code)

### Prompt 1 — Scaffold e Estrutura
```
Crie a estrutura completa de diretórios do ATLAS TRADING SYSTEM.

São exatamente 6 componentes principais:
1. Rust Collector (systemd: atlas-collector.service)
2. ML Engine (Docker)
3. Pandora IA Box (Docker)
4. Fusion + Tier Engine (Docker)
5. Rust Executor (systemd: atlas-executor.service)
6. Meta-Learning Engine (Docker)

SEM CONTAINERS DE ORÁCULOS PYTHON — todos os oráculos rodam como tasks tokio no Rust Collector.

BYBIT = EXCHANGE DE EXECUÇÃO. Binance = apenas dados de mercado via WebSocket.

PYTH = ORÁCULO PRIMÁRIO (SDK Rust). Chainlink = backup via alloy-rs.

Crie todos os arquivos com placeholder mínimo válido.
Crie .env.example com todas as variáveis.
Liste todos os arquivos criados e confirme a estrutura.
```

### Prompt 2 — Proto Files e gRPC
```
Crie proto/collector_data.proto e proto/executor_control.proto.

FILE: proto/collector_data.proto
syntax = "proto3";
package collector;

message OHLCVRequest { string symbol = 1; string timeframe = 2; int32 limit = 3; }
message Candle { int64 timestamp_ms = 1; double open = 2; double high = 3; double low = 4; double close = 5; double volume = 6; }
message OHLCVResponse { string symbol = 1; string timeframe = 2; repeated Candle candles = 3; }

message MicroRequest { string symbol = 1; }
message MicroResponse {
  string symbol = 1; double vpin = 2; double buy_sell_aggressor_ratio = 3;
  double book_delta_velocity = 4; double absorption_score = 5;
  double micro_slope = 6; double movement_energy = 7; int64 updated_at_ms = 8;
}

message OracleRequest { string symbol = 1; }
message OracleSnapshot {
  double bybit_price = 1; double pyth_price = 2; double chainlink_price = 3;
  double pyth_deviation_pct = 4; double chainlink_deviation_pct = 5;
  double chainlink_dev_gradient_10m = 6; bool price_oracle_safe = 7;
  double conflict_score = 8; int32 next_funding_reset_min = 9;
  string funding_timing_risk = 10; string session_state = 11;
  bool pause_window_active = 12; int64 updated_at_ms = 13;
}

service CollectorData {
  rpc GetLatestOHLCV(OHLCVRequest) returns (OHLCVResponse);
  rpc GetMicrostructure(MicroRequest) returns (MicroResponse);
  rpc GetOracleSnapshot(OracleRequest) returns (OracleSnapshot);
}

FILE: proto/executor_control.proto
syntax = "proto3";
package executor;

message EmergencyRequest { string reason = 1; }
message EmergencyResponse { bool success = 1; string message = 2; }
message PauseRequest { int32 duration_seconds = 1; string reason = 2; }
message PauseResponse { bool success = 1; }

service ExecutorControl {
  rpc EmergencyCloseAll(EmergencyRequest) returns (EmergencyResponse);
  rpc PauseTrading(PauseRequest) returns (PauseResponse);
}

Crie rust_collector/build.rs e rust_executor/build.rs para compilar os protos.
Crie ml_engine/proto_gen.sh para gerar Python stubs via grpc_tools.protoc.
```

### Prompt 3 — Rust Collector
```
Crie o Rust Collector completo com todas as tasks independentes.

DEPENDÊNCIAS (Cargo.toml):
tokio, serde, serde_json, tokio-tungstenite, futures-util, redis, reqwest, tonic, prost, tracing, tracing-subscriber, anyhow, chrono, uuid, tokio-postgres, deadpool-postgres, quick-xml, pyth-sdk, alloy

TASKS (tokio::spawn):
- WebSocket: binance_ws (OHLCV+trades+OB), bybit_ws (Funding+OI+Liq)
- Oráculos HTTP: pyth (3s), chainlink (30s), deribit (5min), coinglass (5min), fear_greed (1h), macro_data (1h), etf_flows (4h), whale_alert (15min), news (15min), economic_calendar (4h)
- Microestrutura: vpin (5s), aggressor (5s), book_delta (5s), absorption (5s)
- Métricas: conflict_score (30s), session_state (60s), funding_countdown (60s), movement_energy (5s)
- Infra: grpc_server, db_writer (flush 1s), heartbeat (5s)

Cada task é independente — falha em uma não derruba o processo.
Reconexão automática com backoff exponencial.
Fallback de oráculos (Pyth offline → Chainlink assume).

Implemente gRPC server para servir dados ao ML Engine.
Implemente db_writer com batch e flush a cada 1000ms.
Implemente sistema de alertas (OracleOffline, SpreadAnomaly, etc.).
```

### Prompt 4 — ML Engine
```
Crie o ML Engine completo em Python 3.12.

STACK: FastAPI, Polars, DuckDB, LightGBM, XGBoost, RandomForest, hmmlearn, ta-lib

COMPONENTES:
1. feature_builder.py — 100+ features (tendência, volatilidade, momentum, volume, microestrutura, correlações, CEX, on-chain, sentimento, derivativos)
2. regime_classifier.py — 8 regimes com guardrails (trending_up/down, ranging_low/high_vol, risk_on/off, volatile, systemic)
3. ensemble.py — LightGBM + XGBoost + RF com Platt Scaling
4. volume_profile.py — POC + Value Area + poc_entry_quality
5. sentiment_scorer.py — VADER offline + keywords + Haiku condicional
6. correlation_tracker.py — BTC-ETH-SOL correlações
7. correlation_modifier.py — 5 regras de modificação de confiança
8. deribit_features.py — P/C ratio + veto logic
9. macro_features.py — correlações DXY/SPY/VIX rolling 4h
10. drift_detector.py — Kolmogorov-Smirnov test
11. circuit_breaker.py — proteção contra falhas consecutivas
12. confidence_decay.py — decaimento de confiança por histórico

Crie models/timeseal.py com @dataclass de 11 blocos e 90+ campos.
Implemente backpressure LIFO com asyncio.Queue(maxsize=1).
Implemente FastAPI server com endpoints /health, /regime, /retrain, /timeseal/{sym}/{tf}.
```

### Prompt 5 — Pandora IA Box
```
Crie a Pandora IA Box completa em Python 3.12.

PRINCÍPIOS ABSOLUTOS:
- LLMs nunca executam trades
- LLMs nunca calculam indicadores
- LLMs nunca definem lote
- Todos os prompts são hardcoded e versionados
- Temperature sempre 0.0 (máximo 0.1)
- Timeout 2.5s por chamada
- Workers completamente isolados
- Validation pipeline rigorosa

COMPONENTES:
1. 6 Workers especializados (Trend, Momentum, Regime, Reversal, News, Sentiment)
2. 5 Providers (OpenAI, Anthropic, Gemini, Qwen, DeepSeek)
3. Router por tier (0-3: fallback, 4-6: primário, 7-9: primário+validador)
4. Validation Pipeline (JSON → Schema → Range → Coherence → Anomaly)
5. Cache Manager com fingerprint (Redis)
6. Entropy Engine (mede contradição interna)
7. Safe Mode Guard (8 condições)
8. Model Drift Detector (Kolmogorov-Smirnov)
9. Prompt Version Snapshot

Crie 6 arquivos .prompt em prompts/ com estrutura: Identidade + Proibições + Few-shot + Schema.
Implemente async orchestration com retry e fallback.
Implemente FastAPI server com POST /analyze retornando PandoraSignal.
```

### Prompt 6 — Fusion + Tier Engine
```
Crie o Fusion + Tier Engine em Python 3.12.

FUSION ENGINE:
- Recebe MLSignal + PandoraWorkerSignals + EntropyResult + context
- Pesos dinâmicos por regime (6 regimes, pesos diferentes para cada)
- Context modifiers independentes de LLM (spread, sessão, drawdown, notícias)
- Verificação de coerência ML ↔ Pandora (+5 se concordam, -10 se divergem)
- Entropy penalty (-30 se caótico, bloqueia se regime CHAOTIC)
- Saída: FusionResult com market_quality_score

TIER ENGINE:
- Score → Tier (tabela de thresholds)
- 10 Tiers completos (0-9) com perfis detalhados
- Decay automático: drawdown, losses, spread, sessão, notícia iminente, entropy
- Strategy mode selector: TREND_FOLLOW, MEAN_REVERSION, DEFENSIVE, SCALP, OBSERVATION
- Saída: tier final + decay aplicado + strategy_mode

Crie config/tiers.yaml com perfis completos dos 10 tiers.
Crie config/regime_weights.yaml com pesos por regime.
Crie config/strategy_modes.yaml com modos operacionais.
```

### Prompt 7 — Rust Executor
```
Crie o Rust Executor completo com Safety State Machine.

DEPENDÊNCIAS (Cargo.toml):
tokio, serde, serde_json, redis, reqwest, tonic, prost, tracing, tracing-subscriber, anyhow, chrono, uuid, tokio-postgres, deadpool-postgres

COMPONENTES:
1. Safety State Machine (NORMAL → TACTICAL → FAILSAFE → PANIC)
2. Heartbeat Monitor (detecta Pandora offline)
3. 15 Validações Sequenciais (safety, staleness, regime, oracles, session, calendar, funding, drawdown, exposure, size, leverage, RR, SL, hardcoded_rules)
4. Oracle Check (Pyth + Chainlink sanity)
5. Regime Guardrails (lê do Redis)
6. Hardcoded Rules (lê do Redis)
7. Session Check (pausas automáticas)
8. Funding Check (30min antes do reset)
9. Exposure Check (correlation-adjusted)
10. Order Manager (coloca ordens na Bybit)
11. Partial Entry (2 tranches 60%+40%)
12. Trailing Stop (breakeven + trailing adaptativo)
13. Time-Exit (M15→8h, H1→24h, H4→36h)
14. Tactical Scalper (modo tático quando Pandora offline)
15. Shadow Paper Trading (simula trades em paralelo)

Implemente gRPC client para receber comandos do Fusion+Tier.
Implemente leitura de /dev/shm/atlas/atlas_state.json (estado compartilhado).
Implemente sistema de alertas via Redis PUB/SUB.
```

### Prompt 8 — Meta-Learning Engine
```
Crie o Meta-Learning Engine em Python 3.12.

RESPONSABILIDADE: Substitui o Hermes Agent online — analisa padrões offline, sugere ajustes, nunca opera.

COMPONENTES:
1. analyzer.py — processo batch que roda a cada 4-6 horas
2. loss_autopsy.py — 7 verificações programáticas (<100ms, sem LLM)
3. hardcoded_rules_engine.py — deriva regras de padrões com acurácia ≥78% e amostra ≥20
4. rag_manager.py — Dual ChromaDB (trade_memory + loss_autopsy)
5. shadow_mode.py — testa novos parâmetros em paralelo
6. report_generator.py — gera relatório para aprovação humana
7. telegram_notifier.py — envia sugestões via Telegram

Crie scripts/rag_bootstrap.py para pré-popular ChromaDB com 15-30 dias simulados.
Implemente temporal decay com half-life 30 dias.
Implemente aprovação manual de regras via Telegram.
```

### Prompt 9 — Docker Compose e Deploy
```
Crie docker-compose.yml com 7 containers:
1. redis (com AOF)
2. timescaledb
3. chromadb
4. ml-engine
5. pandora
6. fusion-tier
7. meta-learning

Rust Collector e Rust Executor são systemd services, NÃO Docker.

Crie scripts/install_systemd.sh para instalar os 2 serviços systemd.
Crie scripts/deploy.sh para deploy completo.
Crie scripts/health_check.sh para verificar saúde do sistema.

Configure volumes persistentes para dados.
Configure healthchecks para todos os containers.
Configure networks (atlas-net bridge).
```

### Prompt 10 — Grafana Dashboards
```
Crie 4 dashboards Grafana:

1. atlas_main.json — Operacional
   - PnL acumulado (time series)
   - Trades abertos (table, 10s refresh)
   - Heartbeats 4 componentes (stat verde/vermelho via Redis GET)
   - Regime atual (stat, cor por regime)
   - Conflict Score BTC/ETH (gauge 0-1)
   - VPIN BTC/ETH (gauge)
   - Session State
   - Latência ML
   - Alertas (log panel)
   - Win Rate 7d
   - Economic Calendar próximas 24h

2. atlas_autopsy.json — Aprendizado
   - Autopsias recentes (table): symbol, warning_flags, poc_entry_quality, conflict_score
   - Distribuição de flags (bar chart)
   - Regras codificadas (table)
   - Win Rate com RAG vs sem RAG
   - Autopsy Pattern Match Rate 30d

3. atlas_session.json — Sessões de Mercado
   - Win Rate por Sessão (bar)
   - PnL por hora UTC x dia da semana (heatmap)
   - Shadow vs Live (time series sobrepostos)
   - Slippage cost por semana (bar)

4. atlas_correlations.json — Correlações
   - BTC-ETH corr 4h/1h (time series)
   - ETH/BTC ratio e slope
   - BTC Dominance
   - BTC/DXY corr
   - BTC/SPY corr
   - VIX com zonas coloridas (<15 verde, 15-30 amarelo, >30 vermelho)
   - Correlation Modifier por trade (bar +/-)

Crie grafana/datasources/timescaledb.yml para provisioning automático.
```

### Prompt 11 — Testes e Validação
```
Crie testes unitários e de integração para todos os componentes.

PYTHON:
- Testes para feature_builder, regime_classifier, ensemble
- Testes para todos os 6 Workers da Pandora
- Testes para Validation Pipeline
- Testes para Fusion Engine e Tier Engine
- Testes para Meta-Learning (loss_autopsy, hardcoded_rules)
- Cobertura >80%

RUST:
- Testes unitários para cada task do Collector
- Testes para Safety State Machine
- Testes para 15 validações
- Testes para Partial Entry e Trailing Stop
- Testes para Shadow Trading

INTEGRAÇÃO:
- Teste end-to-end: Market Data → Collector → ML → Pandora → Fusion → Tier → Executor → Bybit
- Teste de resiliência: derrubar cada componente e verificar recovery
- Teste de fallback: simular falha de oráculos e verificar degradação graciosa

Crie scripts de validação final que verificam:
- Todos os imports Python funcionando
- Rust compilando sem errors
- Docker Compose válido
- TimescaleDB com 14+ tabelas e 4 views
- Redis publicando todas as keys necessárias
- gRPC server respondendo
- Systemd services ativos
- ChromaDB com 2 coleções
- Grafana com 4 dashboards
```

---

## CHECKLIST DE VALIDAÇÃO FINAL

```bash
# === PYTHON ===
find ml_engine pandora fusion_tier meta_learning -name "*.py" ! -path "*__pycache__*" \
  -exec python3 -m py_compile {} \; && echo "Sintaxe Python OK"

python3 -c "from ml_engine.cex_intelligence.models.timeseal import TimeSeal; t = TimeSeal(); print(f'TimeSeal: {len(t.__dataclass_fields__)} campos')"
# Esperado: 90+ campos

python3 -c "from pandora.workers.trend_worker import TrendWorker; print('OK')"
python3 -c "from fusion_tier.fusion_engine import FusionEngine; print('OK')"
python3 -c "from fusion_tier.tier_engine import TierEngine; print('OK')"
python3 -c "from meta_learning.loss_autopsy import LossAutopsyEngine; print('OK')"
python3 -c "from meta_learning.rag_manager import AtlasRAGManager; print('OK')"

# === RUST ===
cd rust_collector && cargo check 2>&1 | grep "^error" | wc -l
# Esperado: 0

cd ../rust_executor && cargo check 2>&1 | grep "^error" | wc -l
# Esperado: 0

# === DOCKER ===
docker compose config --quiet && echo "COMPOSE VALID"
docker compose config | grep "container_name" | sort
# Esperado: 7 containers

# === BANCO DE DADOS ===
docker compose up -d timescaledb && sleep 15
docker exec -i atlas-db psql -U atlas atlasdb < scripts/init_db.sql
docker exec atlas-db psql -U atlas atlasdb -c "\dt" | grep -c "TABLE"
# Esperado: >= 14

docker exec atlas-db psql -U atlas atlasdb -c "\d trades" | \
  grep -E "session_at_entry|poc_entry_quality|vpin_at_entry|tranche_split|hardcoded_rules"
# Esperado: 5+ colunas

docker exec atlas-db psql -U atlas atlasdb -c "\dv" | \
  grep -E "session_perform|shadow_vs_live|autopsy_patterns|rules_effect"
# Esperado: 4 views

# === REDIS APÓS COLLECTOR ===
sudo systemctl start atlas-collector && sleep 15

redis-cli HGETALL atlas:microstructure:btcusdt | grep vpin
# Esperado: vpin com valor numérico

redis-cli HGETALL atlas:oracle_snapshot | grep pyth_price
# Esperado: pyth_price com valor

redis-cli HGETALL atlas:session_state | grep session
# Esperado: session com nome da sessão atual

redis-cli HGETALL atlas:regime_guardrails | grep max_leverage
# Esperado: max_leverage com valor numérico (vem do ML Engine)

# === GRPC ===
grpcurl -plaintext localhost:50051 list
# Esperado: collector.CollectorData

# === SHARED MEMORY (após Pandora inicializar ~2min) ===
cat /dev/shm/atlas/atlas_state.json
# Esperado: JSON válido com macro_trend, regime, version

# === CHROMADB ===
curl -s http://localhost:8200/api/v1/collections | python3 -c "
import sys, json
d = json.load(sys.stdin)
names = [c['name'] for c in d]
required = ['atlas_trade_memory', 'atlas_loss_autopsy']
missing = [c for c in required if c not in names]
print('ChromaDB collections:', names)
print('Missing:', missing)
"

# === RAG BOOTSTRAP ===
python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT
# Esperado: "Bootstrap concluído: N trades carregados."

# === SYSTEMD ===
systemctl is-active atlas-collector && echo "atlas-collector ATIVO"
systemctl is-active atlas-executor && echo "atlas-executor ATIVO"

# === CONTAGEM FINAL ===
find . \( -name "*.rs" -o -name "*.py" -o -name "*.proto" \
         -o -name "*.toml" -o -name "*.yml" -o -name "*.sql" \
         -o -name "*.sh" \) \
  | grep -v "__pycache__" | grep -v "target/" | wc -l
# Esperado: > 80 arquivos
```

---

## RESUMO ESPERADO

**Python:**
- TimeSeal com 90+ campos
- Todos os módulos importando sem errors
- 6 Workers Pandora funcionais
- Fusion + Tier Engine completos
- Meta-Learning Engine com RAG e Loss Autopsy

**Rust:**
- 2 crates (Collector + Executor) compilando sem errors
- Collector com todas as tasks independentes
- Executor com Safety State Machine e 15 validações

**Docker:**
- 7 containers (Redis, TimescaleDB, ChromaDB, ML, Pandora, Fusion+Tier, Meta-Learning)
- Rust Collector e Executor como systemd services

**TimescaleDB:**
- 14+ tabelas
- 4 views
- 10+ novas colunas em trades

**Redis:**
- Microestrutura, oracle_snapshot, session_state, regime_guardrails, calendar publicando

**gRPC:**
- Collector server em :50051

**Systemd:**
- atlas-collector e atlas-executor ativos

**ChromaDB:**
- 2 coleções com dados do rag_bootstrap

**Grafana:**
- :3000 com 4 dashboards

**ML Engine:**
- /health ok

**Sistema pronto para TESTNET + PAPER TRADING**

Verificar: `BYBIT_TESTNET=true`, `PAPER_TRADING=true` no .env

---

## CONCLUSÃO

**ATLAS Trading System** é a fusão definitiva dos melhores componentes dos sistemas HERMES e PANDORA, eliminando suas fraquezas e criando um sistema institucional de trading algorítmico.

### Pontos-Chave

1. **Não usa Hermes Agent como gestor online** — substitui por Meta-Learning Engine offline
2. **Rust Collector + Executor** — velocidade e segurança de microssegundos
3. **Pandora IA Box** — interpretação contextual determinística com workers especializados
4. **Fusion + Tier Engine** — ponderação por regime com 10 tiers adaptativos
5. **Meta-Learning Engine** — aprendizado offline supervisionado com RAG e Hardcoded Rules
6. **15 validações sequenciais** — proteção inviolável no Executor
7. **Uso inteligente de notícias** — não apenas pausa, analisa se é favorável ou desfavorável
8. **Gestão de capital adaptativa** — tier + regime + contexto
9. **Shadow Mode** — testa mudanças antes de aplicar
10. **Resiliência em camadas** — fallback automático de oráculos e Safety State Machine

### Filosofia

```
"Inteligência contextual determinística + Execução matemática inviolável + Aprendizado offline supervisionado"
```

ATLAS não é um chatbot trader. É um **sistema operacional probabilístico adaptativo** onde:
- **IA interpreta** (dentro de limites rígidos)
- **Executor decide** (com regras invioláveis)
- **Tier controla agressividade** (baseado em confluência)
- **Regime controla comportamento** (pesos dinâmicos)
- **Meta-Learning evolui offline** (com supervisão humana)

Este é o blueprint definitivo para um sistema de trading autônomo 24/7, pronto para ser codificado do zero por um Code Agent em qualquer IDE moderno.