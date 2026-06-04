# ARES TRADING SYSTEM
## Blueprint Definitivo de Codificação — v1.0
### Documento autossuficiente para Agentic IDE (Claude Code, Antigravity, Cursor)

---

> **ARES** — Adaptive Regime Execution System  
> Sistema de trading quantitativo híbrido 24/7 com múltiplos perfis de capital,  
> estratégias adaptativas por regime e execução soberana de baixa latência.  
> **"A melhor análise forma a melhor entrada. Cautela é covardia disfarçada."**

---

## ÍNDICE

1. [Filosofia e Decisões Arquiteturais](#1-filosofia-e-decisões-arquiteturais)
2. [Arquitetura Geral — 7 Componentes](#2-arquitetura-geral--7-componentes)
3. [Componente 1 — Rust Data Engine](#3-componente-1--rust-data-engine)
4. [Componente 2 — ML Engine](#4-componente-2--ml-engine)
5. [Componente 3 — ORACLE Box (IA Controlada)](#5-componente-3--oracle-box-ia-controlada)
6. [Componente 4 — Fusion Engine](#6-componente-4--fusion-engine)
7. [Componente 5 — Tier Engine + Capital Profiles](#7-componente-5--tier-engine--capital-profiles)
8. [Componente 6 — Rust Executor Soberano](#8-componente-6--rust-executor-soberano)
9. [Componente 7 — Auditor Offline (Hermes-Lite)](#9-componente-7--auditor-offline-hermes-lite)
10. [O Contrato Central — AresSignal](#10-o-contrato-central--aressignal)
11. [Gestão de Capital Multi-Perfil](#11-gestão-de-capital-multi-perfil)
12. [Estratégias por Regime](#12-estratégias-por-regime)
13. [Gestão de Posições — Arsenal Completo](#13-gestão-de-posições--arsenal-completo)
14. [Sistema de Notícias e Eventos como Arma](#14-sistema-de-notícias-e-eventos-como-arma)
15. [Banco de Dados e Observabilidade](#15-banco-de-dados-e-observabilidade)
16. [Gestão de Falhas e Degradação Graciosa](#16-gestão-de-falhas-e-degradação-graciosa)
17. [Stack Tecnológica Completa](#17-stack-tecnológica-completa)
18. [Estrutura de Pastas](#18-estrutura-de-pastas)
19. [Variáveis de Ambiente (.env)](#19-variáveis-de-ambiente-env)
20. [Fases de Implementação](#20-fases-de-implementação)
21. [Prompts para o Agente no IDE](#21-prompts-para-o-agente-no-ide)

---

## 1. FILOSOFIA E DECISÕES ARQUITETURAIS

### Por que não usar o Hermes Agent (Nous Research) como orquestrador

O Hermes Agent (Nous Research) é um agente LLM autônomo — ele raciocina em loops, usa ferramentas, toma iniciativas. No trading em tempo real, isso é o problema:

- **Loops imprevisíveis**: latência variável de 2s a 30s+ quando encadeia tool calls
- **Sem garantia de schema**: resposta livre mesmo com instruções de formato
- **Deriva de comportamento**: com histórico de contexto longo, muda de personalidade
- **Não é determinístico**: a mesma entrada pode produzir saídas diferentes

**Decisão**: Hermes Agent é relegado ao papel de **auditor offline batch** — ele analisa logs depois que os trades aconteceram, nunca em tempo real. No caminho crítico, usamos LLMs como **sensores controlados** (ORACLE Box), não como agentes.

### Regras que nunca se quebram

| Regra | Razão |
|---|---|
| LLM nunca executa ordem | Latência e imprevisibilidade |
| LLM nunca calcula indicador | Python/Rust calculam com precisão determinística |
| LLM nunca define tamanho de posição | Domínio exclusivo do Executor |
| LLM nunca altera risco em runtime | Hermes sugere; humano aprova offline |
| Executor é soberano | Hard limits invioláveis mesmo com sinal tier 9 |
| Prompts são firmware | Hardcoded, versionados, imutáveis em runtime |
| Notícias são oportunidade, não pausa | O sistema analisa e age — não se esconde |

### O modelo mental correto

```
Rust Data Engine  = sensores (dados brutos, sem opinião)
ML Engine         = matemático (probabilidades, regimes)
ORACLE Box        = analistas contextuais (interpretam, não decidem)
Fusion Engine     = mesa de decisão (pondera tudo por regime)
Tier Engine       = gerente de risco (define intensidade da aposta)
Rust Executor     = leão de chácara + piloto (executa rápido, sem improviso)
Auditor Offline   = chefe da equipe (analisa depois, sugere mudanças)
```

---

## 2. ARQUITETURA GERAL — 7 COMPONENTES

```
┌──────────────────────────────────────────────────────────────────────┐
│  RUST DATA ENGINE (binário único, tokio tasks)                       │
│  WebSocket: Bybit + Binance (OHLCV, Ticks, OB, Funding, OI, Liq)    │
│  Oráculos HTTP: Pyth(3s) · Chainlink(30s) · Deribit(5m)             │
│             Coinglass(5m) · Fear&Greed(1h) · Glassnode(1h)          │
│             CryptoQuant(1h) · Yahoo Finance(1h) · Whale Alert(15m)  │
│             CryptoPanic+CoinDesk RSS(15m) · ForexFactory RSS(4h)    │
│  Microestrutura(5s): VPIN · Aggressor · Book Delta · Absorption      │
│  → PostgreSQL/TimescaleDB + Redis Streams + gRPC Server              │
└────────────────────────┬─────────────────────────────────────────────┘
                         │ raw data
          ┌──────────────┴───────────────┐
          ▼                              ▼
┌──────────────────┐          ┌──────────────────────────────────────┐
│  ML ENGINE       │          │  ORACLE BOX (Python async)           │
│  Python 3.12     │          │  8 Workers Especializados            │
│  XGBoost+LGB+RF  │          │  Prompts Constitucionais Hardcoded   │
│  HMM (5 estados) │          │  5 Providers LLM com fallback        │
│  Kalman Filter   │          │  Validation Pipeline (5 camadas)     │
│  120+ features   │          │  Entropy Engine                      │
│  8 regimes       │          │  Cache Fingerprint (técnico+contexto)│
│  → MLSignal      │          │  Model Drift Detector (KS test)      │
│  → regime guards │          │  Credibility Tracker por modelo      │
└─────────┬────────┘          └──────────────────┬───────────────────┘
          │                                      │
          └──────────────────┬───────────────────┘
                             ▼
          ┌──────────────────────────────────────┐
          │  FUSION ENGINE (Python)              │
          │  Pesos Dinâmicos por Regime (8)      │
          │  Context Modifiers (14 condições)    │
          │  ML ↔ ORACLE Coherence Check         │
          │  Entropy Penalty                     │
          │  News Opportunity Scorer             │
          │  → FusionResult + market_quality     │
          └──────────────────┬───────────────────┘
                             ▼
          ┌──────────────────────────────────────┐
          │  TIER ENGINE (Python)                │
          │  Tiers 0–9 + Decay Automático        │
          │  Capital Profile Selector            │
          │  Strategy Mode Selector              │
          │  → AresSignal (contrato JSON final)  │
          └──────────────────┬───────────────────┘
                             │ AresSignal via Redis
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│  RUST EXECUTOR (binário tokio, safety state machine)                │
│                                                                     │
│  Safety: NORMAL → TACTICAL → FAILSAFE → PANIC                      │
│  18 Validações Sequenciais                                          │
│  Sanidade de Oráculos (Pyth + Chainlink)                            │
│  Capital Profile Engine (4 perfis)                                  │
│  Risk Engine (Kelly-like com regime modifier)                       │
│  SL Engine (ATR dinâmico, 8 modos)                                  │
│  TP Engine (parciais + runner, 8 modos)                             │
│  Trailing Engine (4 modos: fixed/adaptive/structural/momentum)      │
│  Position Manager (BE, trailing, parciais, saída por exaustão)      │
│  Tranche Entry (60%+40% com pullback automático)                    │
│  Pyramiding Engine (tier 6+)                                        │
│  News Trade Engine (aproveita volatilidade de eventos)              │
│  Shadow Parallel Executor                                           │
│  → Bybit Perpetuals (<10ms)                                         │
└─────────────────────────────────────────────────────────────────────┘
                             │ trade logs
                             ▼
          ┌──────────────────────────────────────┐
          │  AUDITOR OFFLINE (batch, não RT)     │
          │  Hermes-Lite: Claude Sonnet via API  │
          │  Análise de performance por regime   │
          │  Detecção de padrões de falha        │
          │  Sugestões de calibração (→ humano)  │
          │  Replay Engine com novos parâmetros  │
          └──────────────────────────────────────┘
```

---

## 3. COMPONENTE 1 — RUST DATA ENGINE

### Arquivo: `crates/data_engine/`

Binário único com `tokio::select!` sobre tasks independentes. Falha em uma task não derruba o processo.

### Tasks e Periodicidade

```rust
// src/tasks/mod.rs

pub mod websocket {
    // binance_ws: OHLCV + trades tick-by-tick + order book top 20
    // bybit_ws: funding rate live + OI delta + liquidations
    // Reconexão automática com exponential backoff (1s → 60s)
    // Buffer circular de 1000 ticks por símbolo em /dev/shm
}

pub mod oracles {
    // pyth_task:          3s   — SDK oficial pyth-sdk-rs
    // chainlink_task:     30s  — alloy-rs (Ethereum RPC)
    // deribit_task:       5m   — REST GET /public/get_index_price_names
    // coinglass_task:     5m   — REST funding multi-exchange
    // fear_greed_task:    1h   — alternative.me API
    // macro_task:         1h   — Yahoo Finance (DXY, SPY, VIX, GLD) via HTTP direto
    // glassnode_task:     1h   — NUPL, Exchange Netflow, SOPR
    // cryptoquant_task:   1h   — Exchange Reserve, Miner Flow
    // etf_flows_task:     4h   — Alpha Vantage (IBIT, FBTC)
    // whale_alert_task:   15m  — Whale Alert REST API
    // news_task:          15m  — CryptoPanic + CoinDesk RSS + Reddit (reqwest + quick_xml)
    // calendar_task:      4h   — ForexFactory RSS + datas fixas hardcoded
}

pub mod microstructure {
    // microstructure_task: 5s
    // VPIN por símbolo (bucket_size: BTC=$100k, ETH=$50k, SOL=$15k)
    // Aggressor ratio (taker buy vs sell no último minuto)
    // Book Delta (bid_volume - ask_volume top 5 levels)
    // Absorption Score (ordens grandes absorvidas sem mover preço)
    // Movement Energy = atr_percentile_rank_20 * volume_ratio_vs_avg20
}

pub mod derived {
    // conflict_score_task:    30s — abs(ml_signal - flow_signal)
    // session_state_task:     60s — UTC → Asian/London/NY/Overlap/Off
    // funding_countdown_task: 60s — segundos até próximo reset
    // news_scorer_task:       15m — VADER + keywords (Rust port ou subprocess Python)
}

pub mod infra {
    // grpc_server:    serve CollectorData proto
    // db_writer:      flush para TimescaleDB a cada 1s (batch insert)
    // redis_writer:   atualiza hashes/streams com TTL
    // heartbeat:      5s — publica em hermes:data_engine:heartbeat
}
```

### VPIN Calibrado por Ativo

```toml
# config/vpin.toml
[BTCUSDT]
bucket_size_usd = 100_000    # ~3-5 min em mercado normal
[ETHUSDT]
bucket_size_usd = 50_000
[SOLUSDT]
bucket_size_usd = 15_000
```

### Oracle Sanity (Rust)

```rust
// src/oracle_sanity.rs

pub struct OracleSanity {
    pub pyth_price: f64,
    pub chainlink_price: f64,
    pub bybit_price: f64,
}

impl OracleSanity {
    pub fn check(&self) -> OracleStatus {
        let pyth_dev   = (self.bybit_price - self.pyth_price).abs() / self.bybit_price;
        let chain_dev  = (self.bybit_price - self.chainlink_price).abs() / self.bybit_price;

        match (pyth_dev, chain_dev) {
            (p, c) if p < 0.005 && c < 0.010 => OracleStatus::Healthy,
            (p, _) if p >= 0.005 && p < 0.010 => OracleStatus::PyhtWarning,
            (_, c) if c >= 0.010              => OracleStatus::ChainlinkBlock,
            (p, _) if p >= 0.010              => OracleStatus::BothBlock,
            _                                 => OracleStatus::Healthy,
        }
    }
}
// OracleStatus::ChainlinkBlock → bloqueia execução no Executor
// OracleStatus::BothBlock → size -50%, alerta crítico
// chainlink_dev_gradient_10m publicado como feature ML (precede pump institucional)
```

### Redis Keys Produzidas

```
hermes:market_data                  Stream TTL 30s  → ML Engine
hermes:microstructure:{sym}         Hash  TTL 10s   → ML + Fusion
hermes:oracle_snapshot              Hash  TTL 10s   → ML + Executor
hermes:news_raw                     Stream TTL 2h   → ML (scoring)
hermes:session_state                Hash  TTL 1m    → todos
hermes:economic_calendar            Hash  TTL 4h    → Executor + Fusion
hermes:funding_timing               Hash  TTL 1m    → Executor
hermes:data_engine:heartbeat        SET   TTL 10s
```

### gRPC Proto

```protobuf
// proto/collector.proto
service CollectorData {
  rpc GetLatestOHLCV(OHLCVRequest)         returns (OHLCVResponse);
  rpc GetMicrostructure(MicroRequest)      returns (MicroResponse);
  rpc GetOracleSnapshot(OracleRequest)     returns (OracleSnapshot);
  rpc GetNewsScores(NewsRequest)           returns (NewsScores);
  rpc StreamTicks(TickRequest)             returns (stream Tick);
}
```

---

## 4. COMPONENTE 2 — ML ENGINE

### Arquivo: `services/ml_engine/`

**Regra absoluta**: nenhum LLM toca aqui. Matemática pura.

### Feature Engineering (120+ features)

```python
# ml_engine/features.py

class FeatureBuilder:
    """
    Constrói 120+ features a partir do MarketSnapshot.
    Todos os cálculos são determinísticos.
    """

    def build(self, snap: MarketSnapshot) -> dict:
        return {
            # Tendência (25)
            "ema_9": snap.ema_9,
            "ema_21": snap.ema_21,
            "ema_50": snap.ema_50,
            "ema_200": snap.ema_200,
            "ema_9_slope": snap.ema_9_slope,     # normalizado -1 a +1
            "ema_cross_9_21": 1 if snap.ema_9 > snap.ema_21 else -1,
            "ema_spread_pct": (snap.ema_9 - snap.ema_50) / snap.price,
            "adx": snap.adx,
            "adx_slope": snap.adx_slope,
            "plus_di": snap.plus_di,
            "minus_di": snap.minus_di,
            "di_spread": snap.plus_di - snap.minus_di,
            "ichimoku_above_cloud": 1 if snap.price > snap.kijun else -1,
            "donchian_position": (snap.price - snap.donchian_low) / (snap.donchian_high - snap.donchian_low + 1e-9),
            "structure_score": {"higher_highs": 1, "ranging": 0, "lower_lows": -1, "choppy": 0}[snap.structure],
            "price_vs_vwap_pct": (snap.price - snap.vwap) / snap.vwap,
            "poc_distance_pct": (snap.price - snap.poc_price) / snap.price,
            "inside_value_area": 1 if snap.inside_value_area else 0,
            "breakout_from_va": 1 if snap.breakout_from_va else 0,
            "poc_strength": snap.poc_strength,
            "ema_alignment_score": sum([
                snap.ema_9 > snap.ema_21,
                snap.ema_21 > snap.ema_50,
                snap.ema_50 > snap.ema_200,
            ]) / 3.0,  # 0, 0.33, 0.67, 1.0

            # Volatilidade (15)
            "atr_14": snap.atr_14,
            "atr_normalized": snap.atr_14 / snap.price,
            "atr_vs_avg_14": snap.atr_14 / snap.atr_avg_14,
            "atr_vs_avg_50": snap.atr_14 / snap.atr_avg_50,
            "bb_width": snap.bb_width,
            "bb_position": snap.bb_position,   # 0=lower, 0.5=mid, 1=upper
            "atr_state_enc": {"contracting": 0, "normal": 0.5, "expanding": 0.8, "extreme": 1.0}[snap.atr_state],
            "hv_20": snap.historical_volatility_20,
            "hv_ratio": snap.hv_20 / (snap.hv_50 + 1e-9),
            "movement_energy": snap.atr_percentile_rank_20 * snap.volume_ratio_vs_avg20,

            # Momentum (20)
            "rsi_14": snap.rsi_14,
            "rsi_slope": snap.rsi_slope,
            "rsi_extreme": 1 if snap.rsi_14 > 75 or snap.rsi_14 < 25 else 0,
            "rsi_divergence": snap.rsi_divergence,   # -1=bearish div, 0=none, 1=bullish div
            "macd_hist": snap.macd_hist,
            "macd_hist_slope": snap.macd_hist_slope,
            "macd_cross": snap.macd_cross,    # 1=bullish, -1=bearish, 0=none
            "stoch_k": snap.stoch_k,
            "stoch_d": snap.stoch_d,
            "stoch_cross": 1 if snap.stoch_k > snap.stoch_d else -1,
            "cci_14": snap.cci_14 / 200.0,   # normalizado
            "mfi_14": snap.mfi_14,
            "roc_10": snap.roc_10,
            "momentum_composite": (snap.rsi_14/100 + snap.macd_hist_slope + snap.stoch_k/100) / 3,

            # Volume e Fluxo (15)
            "volume_ratio": snap.volume_vs_avg20,
            "volume_delta": snap.taker_buy_ratio,   # buy/(buy+sell)
            "obv_slope": snap.obv_slope,
            "vwap_distance": abs((snap.price - snap.vwap) / snap.vwap),

            # Microestrutura (8)
            "vpin": snap.vpin,
            "aggressor_ratio": snap.aggressor_ratio,
            "book_delta": snap.book_delta,
            "absorption_score": snap.absorption_score,
            "conflict_score": snap.conflict_score,

            # CEX e Derivativos (10)
            "funding_rate": snap.funding_rate,
            "funding_extreme": 1 if abs(snap.funding_rate) > 0.04 else 0,
            "oi_delta_pct": snap.oi_delta_pct,
            "ls_ratio": snap.long_short_ratio,
            "taker_buy_ratio": snap.taker_buy_volume / (snap.taker_buy_volume + snap.taker_sell_volume + 1e-9),
            "deribit_pc_ratio": snap.deribit_pc_ratio,
            "deribit_iv_30d": snap.deribit_iv_30d,

            # On-Chain (6)
            "nupl": snap.nupl,
            "exchange_netflow": snap.exchange_netflow,
            "whale_inflow": snap.whale_inflow_score,
            "etf_flow_score": snap.etf_flow_score,

            # Sentimento e Macro (7)
            "fear_greed_norm": snap.fear_greed_index / 100.0,
            "news_impact_score": snap.news_impact_score,
            "news_sentiment": snap.news_sentiment_score,  # -1 a +1
            "vix_level": snap.vix_level,
            "spy_trend": snap.spy_trend,   # -1 a +1
            "dxy_trend": snap.dxy_trend,

            # Correlações (8)
            "btc_eth_corr_1h": snap.btc_eth_corr_1h,
            "btc_eth_corr_4h": snap.btc_eth_corr_4h,
            "eth_btc_slope": snap.eth_btc_slope,
            "sol_beta": snap.sol_beta,

            # Contexto (6)
            "session_quality": {"london_ny_overlap": 1, "london": 0.7, "ny": 0.7, "asian": 0.3, "off": 0}[snap.session],
            "news_proximity": 1 if snap.upcoming_news_minutes < 30 else 0,
            "chainlink_dev_gradient": snap.chainlink_dev_gradient_10m,
        }
```

### Ensemble Principal

```python
# ml_engine/ensemble.py

class AresEnsemble:
    """
    XGBoost + LightGBM + RandomForest com votação ponderada.
    Pesos dinâmicos por regime detectado (HMM).
    """

    REGIME_WEIGHTS = {
        "TRENDING_UP_STRONG":   {"xgb": 0.40, "lgb": 0.35, "rf": 0.25},
        "TRENDING_DOWN_STRONG": {"xgb": 0.40, "lgb": 0.35, "rf": 0.25},
        "RANGING_LOW_VOL":      {"xgb": 0.25, "lgb": 0.30, "rf": 0.45},  # RF melhor em range
        "RANGING_HIGH_VOL":     {"xgb": 0.35, "lgb": 0.35, "rf": 0.30},
        "RISK_ON":              {"xgb": 0.40, "lgb": 0.35, "rf": 0.25},
        "RISK_OFF":             {"xgb": 0.30, "lgb": 0.30, "rf": 0.40},
        "NEWS_EVENT":           {"xgb": 0.45, "lgb": 0.35, "rf": 0.20},  # XGB melhor em eventos
        "VOLATILE_PANIC":       {"xgb": 0.0,  "lgb": 0.0,  "rf": 0.0},   # bloqueia tudo
    }

    def predict(self, features: dict, regime: str) -> MLSignal:
        weights = self.REGIME_WEIGHTS.get(regime, self.REGIME_WEIGHTS["RANGING_LOW_VOL"])
        # Bloqueia se pânico
        if weights["xgb"] == 0:
            return MLSignal.block(reason="VOLATILE_PANIC")

        xgb_pred = self.xgb.predict_proba([list(features.values())])[0]
        lgb_pred = self.lgb.predict_proba([list(features.values())])[0]
        rf_pred  = self.rf.predict_proba([list(features.values())])[0]

        # Índice: [SELL, HOLD, BUY]
        ensemble = (
            xgb_pred * weights["xgb"] +
            lgb_pred * weights["lgb"] +
            rf_pred  * weights["rf"]
        )

        direction = ["SELL", "HOLD", "BUY"][ensemble.argmax()]
        direction_score = float(ensemble.max())
        ensemble_agreement = 1.0 - float(np.std(
            [xgb_pred.argmax(), lgb_pred.argmax(), rf_pred.argmax()]
        ))

        return MLSignal(
            direction=direction,
            direction_score=direction_score,
            direction_confidence=direction_score * ensemble_agreement,
            regime=regime,
            ensemble_agreement=ensemble_agreement,
            # ... outros campos
        )
```

### 8 Regimes e Guardrails

```python
# ml_engine/regime_detector.py

REGIME_GUARDRAILS = {
    "TRENDING_UP_STRONG":   {"max_leverage": 8, "max_size_pct": 2.0, "trading": True},
    "TRENDING_DOWN_STRONG": {"max_leverage": 6, "max_size_pct": 1.5, "trading": True},
    "RANGING_LOW_VOL":      {"max_leverage": 3, "max_size_pct": 1.0, "trading": True,  "require_quality": 0.88},
    "RANGING_HIGH_VOL":     {"max_leverage": 2, "max_size_pct": 0.8, "trading": True},
    "RISK_ON":              {"max_leverage": 6, "max_size_pct": 1.5, "trading": True},
    "RISK_OFF":             {"max_leverage": 2, "max_size_pct": 1.0, "trading": True,  "direction_bias": "SHORT"},
    "NEWS_EVENT":           {"max_leverage": 4, "max_size_pct": 1.0, "trading": True,  "news_trade_mode": True},
    "VOLATILE_PANIC":       {"max_leverage": 0, "max_size_pct": 0.0, "trading": False},
}
# Publicado em hermes:regime_guardrails (Redis Hash, TTL 15m)
```

### Saída MLSignal

```python
# ml_engine/models.py

@dataclass
class MLSignal:
    direction:            str    # "BUY" | "SELL" | "HOLD"
    direction_score:      float  # 0–1 (intensidade)
    direction_confidence: float  # 0–1 (certeza do ensemble)
    regime:               str    # 8 regimes
    regime_confidence:    float
    hmm_state:            int    # estado oculto 0–7
    volatility_state:     str    # "LOW"|"NORMAL"|"HIGH"|"EXTREME"
    volatility_score:     float
    atr_percentile:       float
    momentum_score:       float
    momentum_direction:   str    # "accelerating"|"stable"|"decelerating"
    risk_score:           float
    exhaustion_prob:      float
    reversal_prob:        float
    kalman_trend:         float
    ensemble_agreement:   float
    movement_energy:      float  # atr_rank * volume_ratio — CRÍTICO para Trending
    poc_entry_quality:    str    # "near_poc_breakout"|"poc_support"|"inside_va"|"poc_resistance"
    news_opportunity:     bool   # True se regime NEWS_EVENT com alta convicção
    confidence:           float
    timestamp:            datetime
    blocked:              bool = False
    block_reason:         str = ""
```

---

## 5. COMPONENTE 3 — ORACLE BOX (IA CONTROLADA)

### Arquivo: `services/oracle_box/`

A ORACLE Box é a evolução da abordagem Pandora: LLMs como **sensores probabilísticos controlados**, não como agentes.

### 8 Workers Especializados

| Worker | Função | Modelo Principal | Fallback | Entrada exclusiva |
|---|---|---|---|---|
| TrendWorker | Força e direção estrutural | GPT-4o | Qwen-72B | EMA slopes, ADX, structure, VWAP |
| MomentumWorker | Aceleração e qualidade do movimento | Qwen-72B | DeepSeek-V3 | RSI, MACD, volume delta, price action |
| RegimeWorker | Classificação contextual do regime | Claude Sonnet | GPT-4o-mini | ADX, ATR ratio, volume, structure, news_active |
| ReversalWorker | Risco de exaustão e reversão | DeepSeek-V3 | Qwen-72B | RSI, divergences, wick ratio, climax volume |
| NewsWorker | Impacto macro e oportunidade de notícia | Gemini 2.0 Flash | GPT-4o | headlines, upcoming events, VIX state |
| SentimentWorker | Estado emocional do mercado | Claude Sonnet | Gemini 2.0 | fear_greed, funding, L/S ratio, whale flow |
| FlowWorker | Fluxo institucional e on-chain | GPT-4o | Qwen-72B | VPIN, OI delta, ETF flows, Deribit P/C |
| OpportunityWorker | Avalia se evento/notícia é entrada (não pausa) | Claude Haiku | GPT-4o-mini | news_scores, regime, momentum, volatility |

### Princípio do OpportunityWorker (NOVO — diferencial chave)

Em vez de pausar em eventos, o sistema usa o `OpportunityWorker` para decidir se o evento é uma **arma de entrada** ou um **risco a evitar**. Ver seção 14 para detalhes completos.

### Prompts Constitucionais (estrutura padrão obrigatória)

```
# ── CAMADA 1: IDENTIDADE ──────────────────────────────────────────────
Você é [NOME-WORKER] v1.0, classificador especializado em [FUNÇÃO].
Sua ÚNICA função: [FUNÇÃO ESPECÍFICA EM UMA LINHA].
Você não sabe sobre trades, saldos, outros módulos ou decisões de mercado.

# ── CAMADA 2: PROIBIÇÕES ABSOLUTAS ───────────────────────────────────
NUNCA sugira BUY, SELL ou qualquer ação de mercado.
NUNCA inclua texto, explicações ou comentários fora do JSON.
NUNCA invente dados. Use somente o que foi fornecido no input.
NUNCA retorne valores fora dos ranges especificados.
NUNCA altere o schema de output.

# ── CAMADA 3: FEW-SHOT PERMANENTES (3 exemplos) ──────────────────────
[Exemplo A: cenário bullish forte]
[Exemplo B: cenário bearish / reversão]
[Exemplo C: cenário neutro / incerto]

# ── CAMADA 4: SCHEMA OBRIGATÓRIO ─────────────────────────────────────
Responda APENAS com JSON válido neste formato exato:
{ ... schema fixo com ranges explícitos ... }
```

### Prompt Completo — FlowWorker (NOVO)

```
# ── IDENTIDADE ──────────────────────────────────────────────────────
Você é FLOW-SENSOR v1.0, detector de fluxo institucional e on-chain.
Sua função: medir pressão direcional de dinheiro inteligente.

# ── PROIBIÇÕES ABSOLUTAS ─────────────────────────────────────────────
NUNCA sugira operações. NUNCA explique. Retorne SOMENTE JSON.
Penalize funding extremo. Valorize fluxo institucional confirmado.

# ── FEW-SHOT PERMANENTES ─────────────────────────────────────────────
EXEMPLO A — Fluxo institucional comprando:
INPUT:  {"vpin":0.65,"oi_delta_pct":2.1,"etf_flows_score":0.8,"deribit_pc":0.65,"whale_outflow_exchange":true}
OUTPUT: {"institutional_flow":82,"smart_money_direction":"accumulation","funding_risk":12,"confidence":81}

EXEMPLO B — Saída de capital (distribuição):
INPUT:  {"vpin":0.71,"oi_delta_pct":-3.2,"etf_flows_score":-0.5,"deribit_pc":2.4,"whale_inflow_exchange":true}
OUTPUT: {"institutional_flow":24,"smart_money_direction":"distribution","funding_risk":78,"confidence":79}

EXEMPLO C — Neutro sem sinal claro:
INPUT:  {"vpin":0.41,"oi_delta_pct":0.1,"etf_flows_score":0.0,"deribit_pc":1.1,"whale_neutral":true}
OUTPUT: {"institutional_flow":51,"smart_money_direction":"neutral","funding_risk":33,"confidence":68}

# ── SCHEMA OBRIGATÓRIO ───────────────────────────────────────────────
{"institutional_flow":0-100,"smart_money_direction":"accumulation|neutral|distribution","funding_risk":0-100,"confidence":0-100}
```

### Prompt Completo — OpportunityWorker (NOVO)

```
# ── IDENTIDADE ──────────────────────────────────────────────────────
Você é OPPORTUNITY-SENSOR v1.0, avaliador de oportunidades em eventos de mercado.
Sua função: classificar se um evento de notícia/macro representa oportunidade de entrada ou risco a evitar.

# ── PROIBIÇÕES ABSOLUTAS ─────────────────────────────────────────────
NUNCA sugira BUY/SELL. NUNCA explique. Retorne SOMENTE JSON.
Seja objetivo: mercados se movem em eventos. Nem todos são perigo.

# ── FEW-SHOT PERMANENTES ─────────────────────────────────────────────
EXEMPLO A — Evento é oportunidade clara (CPI melhor que esperado):
INPUT:  {"news_impact":72,"news_sentiment":"very_positive","regime":"NEWS_EVENT","momentum":0.7,"volatility":"HIGH"}
OUTPUT: {"opportunity_score":78,"event_type":"macro_catalyst_bullish","trade_direction":"with_momentum","urgency":"high","confidence":76}

EXEMPLO B — Evento é risco (FOMC hawkish surpresa):
INPUT:  {"news_impact":91,"news_sentiment":"very_negative","regime":"NEWS_EVENT","momentum":-0.3,"volatility":"EXTREME"}
OUTPUT: {"opportunity_score":15,"event_type":"macro_shock_bearish","trade_direction":"avoid","urgency":"none","confidence":83}

EXEMPLO C — Evento com ambiguidade (dados mistos):
INPUT:  {"news_impact":58,"news_sentiment":"mixed","regime":"NEWS_EVENT","momentum":0.1,"volatility":"HIGH"}
OUTPUT: {"opportunity_score":42,"event_type":"ambiguous","trade_direction":"wait_for_direction","urgency":"low","confidence":61}

# ── SCHEMA OBRIGATÓRIO ───────────────────────────────────────────────
{"opportunity_score":0-100,"event_type":"macro_catalyst_bullish|macro_catalyst_bearish|macro_shock_bullish|macro_shock_bearish|ambiguous|avoid","trade_direction":"with_momentum|against_panic|wait_for_direction|avoid","urgency":"none|low|medium|high","confidence":0-100}
```

### Configurações Globais LLM

```python
# oracle_box/config/llm_defaults.yaml
temperature:   0.0       # determinismo máximo
max_tokens:    150       # só JSON, sem texto
timeout_sec:   2.5       # nunca trava o sistema
retry_max:     2
retry_delay:   0.3
cache_ttl_sec: 90        # fingerprint inclui contexto de mercado
```

### Roteamento por Tier

```python
# oracle_box/providers/router.py

def get_provider(worker: str, tier: int) -> tuple[str, str | None]:
    """
    Tier 0–3:  só fallback (economiza custo)
    Tier 4–6:  modelo primário
    Tier 7–9:  primário + validador silencioso (ensemble 2 modelos)
    """
    route = WORKER_ROUTING[worker]
    if tier <= 3:
        return route["fallback"], None
    elif tier <= 6:
        return route["primary"], None
    else:
        return route["primary"], route["fallback"]
```

### Validation Pipeline (5 camadas)

```python
# oracle_box/validators/pipeline.py

class ValidationPipeline:
    def validate(self, raw: str, worker: str) -> dict | None:
        # 1. JSON válido          → DESCARTA se inválido
        # 2. Schema presente      → DESCARTA se faltam campos
        # 3. Range 0–100          → DESCARTA se fora do range
        # 4. Coherence validator  → PENALIZA confidence (não descarta)
        # 5. Anomaly detector     → KS test contra histórico do worker
        ...
```

### Entropy Engine

```python
# oracle_box/core/entropy_engine.py

def calculate(workers_output: dict) -> EntropyResult:
    """
    Mede contradição interna entre os 8 workers.
    Alta entropy = sistema incerto = reduz tier.
    """
    # Coleta scores de confiança
    confidences = [w["confidence"] for w in workers_output.values()]
    # Coleta scores direcionais
    directionals = [
        workers_output["trend"]["trend_score"] / 100,
        workers_output["momentum"]["momentum_score"] / 100,
        workers_output["flow"]["institutional_flow"] / 100,
        1 - workers_output["reversal"]["reversal_risk"] / 100,
    ]
    conf_std = float(np.std(confidences))
    dir_std  = float(np.std(directionals))
    entropy_score = min(100, conf_std * 0.4 + dir_std * 100 * 0.6)

    state = (
        "unanimous" if entropy_score < 10 else
        "aligned"   if entropy_score < 25 else
        "mixed"     if entropy_score < 45 else
        "divergent" if entropy_score < 65 else
        "chaotic"
    )
    tier_penalty = {"unanimous": 0, "aligned": 0, "mixed": -1,
                    "divergent": -2, "chaotic": -4}[state]
    return EntropyResult(entropy_score, state, conf_std, dir_std, tier_penalty)
```

### Model Drift Detector (Kolmogorov-Smirnov)

```python
# oracle_box/core/drift_detector.py

def check_drift(model: str, worker: str, recent_window: int = 20) -> dict:
    """
    Compara distribuição recente vs baseline histórico do modelo.
    Alerta quando p_value < 0.05 (95% confiança).
    """
    all_scores = redis.lrange(f"drift:{model}:{worker}:scores", 0, -1)
    recent   = all_scores[:recent_window]
    baseline = all_scores[recent_window:]
    ks_stat, p_value = stats.ks_2samp(recent, baseline)
    drift_detected = p_value < 0.05
    # Se drift: alerta Telegram + weight_multiplier reduzido
    return {"drift_detected": drift_detected, "p_value": p_value, ...}
```

---

## 6. COMPONENTE 4 — FUSION ENGINE

### Arquivo: `services/fusion/`

Pondera ML + ORACLE por regime, aplica modificadores contextuais determinísticos.

### Pesos por Regime (8 regimes)

```python
# fusion/regime_weights.py

REGIME_WEIGHTS = {
    "TRENDING_UP_STRONG": {
        "ml_direction_score":   +0.22,
        "trend_score":          +0.18,
        "momentum_score":       +0.15,
        "movement_energy":      +0.12,    # NOVO — força do movimento
        "institutional_flow":   +0.10,
        "regime_confidence":    +0.08,
        "stability":            +0.05,
        "reversal_risk":        -0.05,
        "news_impact":          -0.03,
        "deceleration_risk":    -0.05,
        "uncertainty":          -0.03,
    },
    "TRENDING_DOWN_STRONG": {
        # Espelho, com SHORT bias
        "ml_direction_score":   +0.22,
        "trend_score":          +0.18,
        "momentum_score":       +0.15,
        "movement_energy":      +0.12,
        "institutional_flow":   +0.10,
        "reversal_risk":        -0.08,
        "regime_confidence":    +0.08,
        "uncertainty":          -0.05,
        "news_impact":          -0.02,
    },
    "RANGING_LOW_VOL": {
        "stability":            +0.25,
        "reversal_risk":        -0.22,    # reversão crítica em range
        "regime_confidence":    +0.15,
        "momentum_score":       +0.12,
        "trend_score":          +0.06,
        "news_impact":          -0.10,
        "uncertainty":          -0.10,
    },
    "RANGING_HIGH_VOL": {
        "stability":            +0.20,
        "reversal_risk":        -0.25,
        "ml_risk_score":        -0.15,
        "momentum_score":       +0.15,
        "regime_confidence":    +0.10,
        "news_impact":          -0.08,
        "uncertainty":          -0.07,
    },
    "RISK_ON": {
        "institutional_flow":   +0.20,
        "trend_score":          +0.18,
        "momentum_score":       +0.15,
        "ml_direction_score":   +0.15,
        "sentiment_score":      +0.10,
        "reversal_risk":        -0.10,
        "uncertainty":          -0.07,
        "news_impact":          -0.05,
    },
    "RISK_OFF": {
        "reversal_risk":        -0.25,
        "ml_risk_score":        -0.20,
        "institutional_flow":   +0.18,
        "stability":            +0.15,
        "sentiment_contrarian": +0.10,   # oportunidade contrária em pânico
        "news_impact":          -0.08,
    },
    "NEWS_EVENT": {
        "opportunity_score":    +0.30,   # OpportunityWorker lidera tudo
        "news_impact":          -0.20,
        "uncertainty":          -0.15,
        "ml_direction_score":   +0.15,
        "momentum_score":       +0.10,
        "institutional_flow":   +0.10,
    },
    "VOLATILE_PANIC": {
        "_block": True,   # bloqueia automaticamente
    },
}
```

### Context Modifiers (determinísticos, sem LLM)

```python
# fusion/context_modifiers.py

CONTEXT_MODIFIERS = {
    # BÔNUS
    "session_london_ny_overlap":    +7,
    "session_london":               +3,
    "high_ensemble_agreement":      +4,    # ensemble_agreement > 0.88
    "movement_energy_high":         +5,    # movement_energy > 0.70
    "poc_near_breakout":            +4,    # poc_entry_quality == "near_poc_breakout"
    "news_opportunity_high":        +8,    # opportunity_score > 70 em NEWS_EVENT

    # PENALIDADES DE SESSÃO
    "session_asian":                -5,
    "session_off":                  -15,

    # PENALIDADES OPERACIONAIS
    "spread_wide":                  -10,
    "spread_very_wide":             -22,
    "drawdown_1pct":                -8,
    "drawdown_2pct":                -18,
    "drawdown_3pct":                -35,
    "losses_2":                     -8,
    "losses_3":                     -16,
    "losses_4":                     -28,
    "losses_5plus":                 -45,

    # PENALIDADES DE EVENTO (só aplicam se opportunity_score < 50)
    "news_30min_risky":             -12,
    "news_15min_risky":             -22,
    "news_5min_risky":              -40,

    # PENALIDADES DE DERIVATIVOS
    "funding_extreme":              -12,   # |funding| > 0.04%
    "deribit_pc_warning":           -8,    # P/C > 2.0 com BUY
    "deribit_pc_veto":              -25,   # P/C > 2.5 com BUY
    "low_movement_energy":          -10,   # movement_energy < 0.30
}
```

### Coerência ML ↔ ORACLE

```python
# fusion/coherence_check.py

def check_ml_oracle_coherence(ml: MLSignal, oracle: OracleSignals) -> int:
    """
    +5 se ML e ORACLE concordam na direção.
    -10 se divergem.
    Exceção: ML HOLD = neutro (não penaliza).
    """
    if ml.direction == "HOLD":
        return 0
    ml_bull    = ml.direction == "BUY"
    oracle_bull = oracle.trend_direction == "bullish"
    return +5 if ml_bull == oracle_bull else -10
```

---

## 7. COMPONENTE 5 — TIER ENGINE + CAPITAL PROFILES

### Arquivo: `services/tier/`

### Score → Tier

```python
SCORE_TO_TIER = [
    (20, 0),  # BLOQUEADO
    (30, 1),  # Micro Exploração (0.10% risco)
    (40, 2),  # Conservador (0.20%)
    (50, 3),  # Leve (0.30%)
    (60, 4),  # Normal (0.35%)
    (70, 5),  # Moderado (0.40%)
    (80, 6),  # Forte (0.45%)
    (88, 7),  # Agressivo (0.45%)
    (94, 8),  # Alta Convicção (0.50%)
    (101, 9), # Oportunidade Rara (0.50%)
]
```

### Tier Decay Automático

```python
def apply_decay(base_tier: int, context: dict, entropy: EntropyResult) -> tuple[int, int]:
    decay = 0
    dd = context["daily_drawdown_pct"]
    decay += 4 if dd >= 2.5 else 2 if dd >= 1.5 else 1 if dd >= 1.0 else 0

    cl = context["consecutive_losses"]
    decay += 5 if cl >= 6 else 4 if cl >= 5 else 3 if cl >= 4 else 2 if cl >= 3 else 1 if cl >= 2 else 0

    if context["spread_state"] == "very_wide": decay += 3
    elif context["spread_state"] == "wide":    decay += 1
    if context["session"] == "off":            decay += 3
    elif context["session"] == "asian":        decay += 1

    mins = context.get("upcoming_news_minutes_risky", 999)
    decay += 5 if mins < 5 else 3 if mins < 15 else 2 if mins < 30 else 0

    decay += abs(entropy.tier_penalty)
    return max(0, base_tier - decay), decay
```

### Capital Profiles (4 perfis)

```python
# tier/capital_profiles.py

CAPITAL_PROFILES = {
    "MICRO": {          # < $500
        "max_leverage":     3,
        "max_size_pct":     0.5,
        "tranche_entry":    False,
        "pyramiding":       False,
        "max_concurrent":   1,
        "symbols":          ["BTCUSDT"],
        "time_exit_m15_h":  4,     # fechar mais rápido (funding)
    },
    "SMALL": {          # $500–$2.000
        "max_leverage":     5,
        "max_size_pct":     1.0,
        "tranche_entry":    False,
        "pyramiding":       False,
        "max_concurrent":   2,
        "symbols":          ["BTCUSDT", "ETHUSDT"],
        "time_exit_m15_h":  6,
    },
    "STANDARD": {       # $2.000–$20.000
        "max_leverage":     8,
        "max_size_pct":     1.5,
        "tranche_entry":    True,
        "pyramiding":       True,   # tier 6+
        "max_concurrent":   3,
        "symbols":          ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        "time_exit_m15_h":  8,
    },
    "ADVANCED": {       # > $20.000
        "max_leverage":     10,
        "max_size_pct":     2.0,
        "tranche_entry":    True,
        "pyramiding":       True,
        "max_concurrent":   5,
        "symbols":          ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        "multi_strategy":   True,  # pode ter TREND + RANGE simultâneos
        "time_exit_m15_h":  8,
    },
}
```

### Strategy Mode Selector

```python
def select_strategy_mode(regime: str, tier: int, signals: dict) -> str:
    if tier <= 1:
        return "OBSERVATION"

    modes = {
        "TRENDING_UP_STRONG":   "TREND_FOLLOW_LONG",
        "TRENDING_DOWN_STRONG": "TREND_FOLLOW_SHORT",
        "RANGING_LOW_VOL":      "MEAN_REVERSION",     # scalps rápidos nas extremidades
        "RANGING_HIGH_VOL":     "DEFENSIVE",
        "RISK_ON":              "TREND_FOLLOW_LONG",
        "RISK_OFF":             "DEFENSIVE",
        "NEWS_EVENT":           "NEWS_TRADE",          # estratégia específica
        "VOLATILE_PANIC":       "BLOCKED",
    }

    mode = modes.get(regime, "TREND_FOLLOW_LONG")

    # Override agressivo em tier alto
    if tier >= 8 and "TREND" in mode:
        mode += "_AGGRESSIVE"

    # Override conservador em RANGING + tier baixo
    if regime in ("RANGING_LOW_VOL", "RANGING_HIGH_VOL") and tier >= 6:
        mode = "MEAN_REVERSION_SCALP"

    return mode
```

---

## 8. COMPONENTE 6 — RUST EXECUTOR SOBERANO

### Arquivo: `crates/executor/`

O componente mais crítico. Recebe o `AresSignal` (JSON) e executa com velocidade de microsegundos. **Não improvisa. Não analisa. Obedece regras e profis.**

### Safety State Machine

```rust
// src/safety/state_machine.rs

pub enum SafetyState {
    Normal,         // Hermes online, operação completa
    Tactical,       // Heartbeat ausente >60s: scalps M5/M15, conf ≥0.85, size 0.5x, lev 2x
    Failsafe,       // Heartbeat ausente >300s: só manter posições existentes
    Panic,          // Bybit ou Redis offline: cancelar TUDO
}

impl SafetyState {
    pub fn update(&mut self, context: &SystemContext) {
        *self = match context.hermes_heartbeat_age_s {
            t if context.bybit_offline || context.redis_offline => SafetyState::Panic,
            t if t > 300 => SafetyState::Failsafe,
            t if t > 60  => SafetyState::Tactical,
            _            => SafetyState::Normal,
        };
    }
}
```

### 18 Validações Sequenciais

```rust
// src/validation/pipeline.rs

pub fn validate(signal: &AresSignal, ctx: &ExecutorContext) -> ValidationResult {
    // 1.  Safety State OK?         → FAILSAFE/PANIC bloqueia
    // 2.  Signal não stale?        → M15:<200ms, M30:<2s, H4:<10s
    // 3.  Regime permite trading?  → VOLATILE_PANIC bloqueia
    // 4.  Pyth sanity OK?          → |Bybit-Pyth| >0.5% = alerta
    // 5.  Chainlink sanity OK?     → |Bybit-Chainlink| >1.0% = bloqueia
    // 6.  Session não em pausa?    → pausa ativa = bloqueia
    // 7.  Economic calendar OK?    → evento alto impacto <2h = bloqueia (exceto NEWS_TRADE)
    // 8.  Funding timing OK?       → <30min reset + funding >0.04% = bloqueia
    // 9.  Daily drawdown OK?       → ≥5% bloqueia 24h; ≥3% size -50%
    // 10. Weekly drawdown OK?      → ≥10% bloqueia 72h
    // 11. Capital profile OK?      → clamp leverage e size silenciosamente
    // 12. Regime guardrails OK?    → aplica max_leverage e max_size do regime
    // 13. Correlation exposure OK? → BTC+ETH corr>0.87: tratar como 1 posição
    // 14. RR ratio OK?             → <2.0 bloqueia
    // 15. Stop Loss presente?      → ausente: aplica SL default conservador
    // 16. ML ↔ ORACLE coherence?  → divergência tier<7: bloqueia
    // 17. Hardcoded Rules OK?      → regras aprendidas do Auditor (≥78% acurácia)
    // 18. Concurrent risk OK?      → >2% simultâneo: bloqueia nova entrada
}
```

### Risk Engine (Rust)

```rust
// src/risk/engine.rs

pub struct RiskEngine;

impl RiskEngine {
    pub fn calculate_size(
        &self,
        tier: u8,
        quality: SignalQuality,
        regime: &Regime,
        context: &RiskContext,
        sl_distance_pct: f64,
        account: &Account,
        capital_profile: &CapitalProfile,
    ) -> Option<f64> {
        // Base risk por tier
        let base_risk_pct = RISK_PER_TIER[tier as usize];

        // Multiplicadores
        let quality_mult = match quality {
            SignalQuality::Excellent => 1.00,
            SignalQuality::Good      => 0.85,
            SignalQuality::Fair      => 0.65,
            SignalQuality::Poor      => 0.40,
        };
        let vol_mult = match context.volatility_state {
            Volatility::Low     => 1.10,
            Volatility::Normal  => 1.00,
            Volatility::High    => 0.80,
            Volatility::Extreme => 0.50,
        };
        let reversal_mult = if context.reversal_risk > 0.60 { 0.60 }
                            else if context.reversal_risk > 0.45 { 0.80 }
                            else { 1.0 };
        // Kelly-like: reduz com drawdown
        let dd_mult = (1.0 - context.daily_drawdown_pct / HARD_LIMIT_DAILY_DD).max(0.3);
        // Regime modifier
        let regime_mult = if context.movement_energy > 0.70 { 1.10 }
                          else if context.movement_energy < 0.30 { 0.60 }
                          else { 1.0 };

        let adjusted = base_risk_pct * quality_mult * vol_mult * reversal_mult * dd_mult * regime_mult;
        let final_risk = adjusted
            .min(HARD_LIMIT_RISK_PER_TRADE)
            .min(capital_profile.max_size_pct);

        let risk_amount = account.balance * (final_risk / 100.0);
        let size = risk_amount / sl_distance_pct / account.balance * account.balance;
        Some(size)
    }
}
```

### SL Engine — 8 Modos

```rust
// src/sl/engine.rs

const SL_MODES: &[(&str, f64, f64, f64)] = &[
    // (nome, atr_mult, min_pct, max_pct)
    ("fixed_tight",      1.0, 0.20, 0.50),
    ("fixed_normal",     1.3, 0.30, 0.80),
    ("atr_tight",        1.5, 0.35, 1.00),
    ("atr_normal",       2.0, 0.50, 1.50),
    ("atr_dynamic",      2.5, 0.60, 2.00),
    ("adaptive_wide",    3.0, 0.80, 3.00),
    ("dynamic_adaptive", 3.5, 1.00, 4.50),
    ("news_wide",        4.0, 1.20, 6.00), // específico para NEWS_TRADE
];
```

### TP Engine — Parciais + Runner

```rust
// src/tp/engine.rs

// Para RANGING (mercado lateral): TPs mais agressivos e frequentes
// Para TRENDING: runner longo com trailing
// Para NEWS_TRADE: TP rápido T1 + runner para capturar spike

const TP_PROFILES: &[(&str, f64, &[f64], bool, f64)] = &[
    // (nome, rr_base, parciais, runner, runner_rr)
    ("conservative_fixed",   1.5, &[1.0],          false, 0.0),
    ("conservative",         1.8, &[1.0, 1.5],     false, 0.0),
    ("partial_conservative", 2.0, &[1.2, 1.8],     false, 0.0),
    ("partial_balanced",     2.5, &[1.5, 2.0],     true,  3.5),
    ("partial_runner",       3.0, &[1.5, 2.5],     true,  5.0),
    ("runner_expansive",     3.5, &[2.0, 3.0],     true,  7.0),
    ("full_runner",          4.0, &[2.0, 3.5],     true,  9.0),
    ("max_runner",           5.0, &[2.5, 4.0],     true,  12.0),
];
```

### Trailing Engine — 4 Modos

```rust
// src/trailing/engine.rs

pub enum TrailingMode {
    Fixed,          // distância fixa em ATR
    Adaptive,       // ATR trailing, aperta se reversal aumenta
    Structural,     // segue EMA lenta (evita stops em pontos matemáticos)
    MomentumBased,  // solto com momentum alto, aperta ao cair
}

// MomentumBased (modo premium para tier 7+):
//   momentum_score > 75 → distance = atr * 3.5 (deixa correr)
//   momentum_score > 55 → distance = atr * 2.5
//   momentum_score <= 55 → distance = atr * 1.5 (aperta)
//   exhaustion_prob > 65 → distance *= 0.65 (aperta ainda mais)
```

### Tranche Entry (Entradas Fracionadas)

```rust
// src/entry/tranche.rs

// Tranche 1 (60%): POST_ONLY imediato → MARKET se não preencher em 30s
// Tranche 2 (40%): LIMIT em pullback 0.35%
//   → Se preço sobe >0.8% sem pullback: entrar a MARKET
//   → Se SL atingido antes: cancelar T2 automaticamente
//   → Timeout 30min: cancelar T2

// Para NEWS_TRADE: entrada única (sem tranche — urgência)
// Para MICRO/SMALL profile: entrada única (tamanho pequeno não justifica split)
```

### Gestão Autônoma de Posições

```rust
// src/position/manager.rs

// BREAKEVEN: ao atingir 1:1 R/R → SL movido para entry + 1 tick
// TRAILING: inicia após breakeven

// FECHAR TOTAL:
//   - exhaustion_prob > 78% E lucro > 0.3%
//   - reversal_risk > 72% E fake_breakout_risk > 65% E lucro > 0.2%
//   - ML + ORACLE concordam na inversão de direção
//   - Regime mudou para VOLATILE_PANIC
//   - Daily drawdown ≥ 3%

// FECHAR PARCIAL (50%):
//   - exhaustion_prob > 55% E lucro > 0.5%

// TIME-EXIT:
//   M15: 8h (MICRO: 4h, SMALL: 6h)
//   H1:  24h
//   H4:  36h
```

### News Trade Engine (NOVO)

```rust
// src/news_trade/engine.rs

// Ativado quando: regime == NEWS_EVENT E opportunity_score > 60
// Estratégia:
//   1. OpportunityWorker classifica direção do evento
//   2. Entrada rápida (sem tranche) assim que volatilidade aumenta
//   3. SL mais largo (news_wide mode = 4x ATR)
//   4. TP rápido: T1 em 1.5 RR (realizar 60%), runner em 5 RR
//   5. Trailing modo Adaptive (aperta rápido após T1)
//   6. Time-exit máximo: 4h (notícias têm efeito curto)
//
// NÃO ativa se:
//   - opportunity_score < 60 (risco > oportunidade)
//   - trade_direction == "avoid"
//   - tier < 4 (convicção insuficiente)
//   - daily_drawdown > 2%
```

### Pyramiding Engine

```rust
// src/pyramiding/engine.rs

// Disponível: tier >= 6, capital profile STANDARD ou ADVANCED
// Condições:
//   - posição em lucro ≥ 0.8 × sl_distance
//   - deceleration_risk < 45%
//   - reversal_risk < 40%
//   - exhaustion_prob < 50%
//   - score >= entry_score * 0.90
//   - concurrent_risk < 1.80%
// Lote: 50% do original
// Máximo: tier 6→2, tier 7→3, tier 8→4, tier 9→5 entradas adicionais
```

---

## 9. COMPONENTE 7 — AUDITOR OFFLINE (HERMES-LITE)

### Arquivo: `services/auditor/`

**Hermes não opera em tempo real.** É um processo batch que roda fora do horário de pico.

```python
# auditor/analyzer.py

HERMES_SYSTEM_PROMPT = """
Você é ARES-AUDITOR v1.0, auditor quantitativo de sistema de trading algorítmico.

FUNÇÃO EXCLUSIVA: Analisar logs de performance e identificar padrões de falha sistêmica.

VOCÊ NUNCA:
- Sugere operações de mercado
- Altera parâmetros do sistema em tempo real
- Toma decisões operacionais

VOCÊ PRODUZ (apenas JSON):
{
  "session_quality": "excellent|good|poor|critical",
  "detected_issues": [
    {"type": "worker_underperformance", "worker": "trend", "detail": "...", "severity": "medium"}
  ],
  "weight_suggestions": {
    "trend_weight": {"current": 0.18, "suggested": 0.15, "reason": "..."}
  },
  "model_suggestions": {...},
  "new_hardcoded_rule_candidates": [
    {"pattern": "ranging + vpin>0.55", "loss_rate": 0.82, "occurrences": 27, "suggested_rule": "..."}
  ],
  "regime_notes": "...",
  "entropy_correlation": "...",
  "priority": "low|medium|high|critical",
  "next_session_recommendation": "..."
}
"""

# Fluxo de aprendizado contínuo:
# 1. Trade fecha com loss → autopsia programática (< 100ms, sem LLM)
#    Flags: VPIN alto? Funding extremo? CircuitBreaker? Drift? Polymarket divergia?
#           Deribit P/C? Conflict Score? News impact não avaliado?
# 2. Autopsia gravada em PostgreSQL + ChromaDB loss_autopsy
# 3. A cada 50+ autopsias com padrão (acurácia ≥ 78%, ≥ 20 ocorrências):
#    Hermes-Lite detecta → propõe regra via Telegram → humano aprova
#    Regra entra em hardcoded_rules → Executor valida na validação 17
```

### Replay Engine

```python
# auditor/replay_engine.py

class ReplayEngine:
    """
    Reprocessa sinais históricos com novos parâmetros.
    Permite validar calibrações antes de aplicar em produção.
    """
    def replay_session(self, session_date: str, new_params: dict | None = None) -> ReplayReport:
        signals = self.db.load_session(session_date)
        for signal in signals:
            if new_params:
                signal = self._apply_params(signal, new_params)
            replayed_tier, _ = tier_engine.calculate(signal)
            # Compara com resultado real → valida calibração
```

### Shadow Paper Trading Paralelo (no Executor)

```rust
// src/shadow/executor.rs

// Cada sinal aprovado gera:
//   1. Trade live (Bybit real)
//   2. Shadow trade (simulado, sem enviar para exchange)
// Comparação periódica:
//   - Slippage real vs simulado
//   - Se divergência > 0.15% consistentemente → rever tipo de ordem
// Usado para validar novos parâmetros antes de aplicar em produção
```

---

## 10. O CONTRATO CENTRAL — AresSignal

```python
# shared/models/ares_signal.py

@dataclass
class AresSignal:
    """
    Contrato imutável entre Tier Engine e Rust Executor.
    Versão deve ser verificada pelo Executor antes de processar.
    """
    ares_version:          str     # "1.0" — breaking change = nova versão

    # Identificação
    signal_id:             str     # UUID
    timestamp:             datetime
    symbol:                str     # "BTCUSDT"
    timeframe:             str     # "M15"

    # Decisão de direção
    direction:             str     # "BUY" | "SELL" — nunca "HOLD" (sinal filtrado)
    tier:                  int     # 0–9
    tier_after_decay:      int
    tier_final:            int
    decay_applied:         int
    strategy_mode:         str     # "TREND_FOLLOW_LONG" | "MEAN_REVERSION" | "NEWS_TRADE" | ...
    signal_quality:        str     # "EXCELLENT" | "GOOD" | "FAIR" | "POOR"
    safe_mode_active:      bool

    # ML Engine
    ml_direction:          str
    ml_confidence:         float
    ml_regime:             str
    ml_movement_energy:    float
    ml_ensemble_agreement: float
    ml_volatility_state:   str
    ml_risk_score:         float
    ml_exhaustion_prob:    float
    ml_poc_entry_quality:  str

    # ORACLE Workers
    oracle_trend_score:          int
    oracle_momentum_score:       int
    oracle_reversal_risk:        int
    oracle_exhaustion_prob:      int
    oracle_regime:               str
    oracle_stability:            int
    oracle_macro_bias:           str
    oracle_news_impact:          int
    oracle_uncertainty:          int
    oracle_sentiment_score:      int
    oracle_sentiment_state:      str
    oracle_contrarian_signal:    int
    oracle_institutional_flow:   int
    oracle_smart_money_direction: str
    oracle_funding_risk:         int
    oracle_opportunity_score:    int    # 0 se não é NEWS_EVENT
    oracle_event_type:           str

    # Fusion
    fusion_market_quality:       float
    fusion_base_score:           float
    fusion_context_modifier:     int
    fusion_entropy_penalty:      int
    fusion_coherence_adj:        int
    fusion_regime:               str

    # Entropy
    entropy_score:               float
    entropy_state:               str
    entropy_tier_penalty:        int

    # Execução hints (Executor ainda valida e pode ajustar)
    suggested_leverage:          int
    suggested_size_pct:          float
    suggested_sl_mode:           str
    suggested_tp_mode:           str
    suggested_trailing_mode:     str
    tranche_entry:               bool
    news_trade_mode:             bool

    # Contexto operacional
    session:                     str
    spread_state:                str
    liquidity_state:             str
    daily_drawdown_pct:          float
    consecutive_losses:          int
    upcoming_news_minutes:       int
    upcoming_news_impact:        str
    news_opportunity_active:     bool

    # Versions de prompt (rastreabilidade)
    prompt_versions:             dict   # {"trend": "v1.2", ...}

    # Meta
    cache_hit:                   bool
    latency_ms:                  int
    models_used:                 list[str]
    capital_profile:             str   # "MICRO" | "SMALL" | "STANDARD" | "ADVANCED"
```

---

## 11. GESTÃO DE CAPITAL MULTI-PERFIL

### Lógica de Seleção Automática de Perfil

```python
# tier/capital_profile_selector.py

def select_capital_profile(account_balance_usdt: float) -> str:
    if account_balance_usdt < 500:
        return "MICRO"
    elif account_balance_usdt < 2_000:
        return "SMALL"
    elif account_balance_usdt < 20_000:
        return "STANDARD"
    else:
        return "ADVANCED"
```

### Regras por Perfil

| Perfil | Capital | Leverage | Size | Tranches | Pyramiding | Symbols |
|---|---|---|---|---|---|---|
| MICRO | <$500 | máx 3x | 0.5% | Não | Não | BTC apenas |
| SMALL | $500–$2k | máx 5x | 1.0% | Não | Não | BTC, ETH |
| STANDARD | $2k–$20k | máx 8x | 1.5% | Sim | Tier 6+ | BTC, ETH, SOL |
| ADVANCED | >$20k | máx 10x | 2.0% | Sim | Tier 6+ | BTC, ETH, SOL + multi-estratégia |

### Sizing Adaptativo por Confluência

```python
# Para STANDARD e ADVANCED, sizing adicional por qualidade:

CONFLUENCE_SIZING = {
    "max": {  # conf > 0.88, conflict < 0.10, RAG win > 75%, movement_energy > 0.80
        "size_multiplier": 1.33,  # ex: 1.5% → 2.0%
    },
    "normal": {  # conf 0.82–0.88
        "size_multiplier": 1.0,
    },
    "weak": {   # regime fraco ou conflict 0.20–0.25
        "size_multiplier": 0.53,  # ex: 1.5% → 0.8%
    },
    "degraded": {  # oráculo ausente
        "size_multiplier": 0.33,  # ex: 1.5% → 0.5%
    },
}
```

---

## 12. ESTRATÉGIAS POR REGIME

### TREND_FOLLOW (Trending)

- `movement_energy > 0.65` obrigatório
- Entrada no pullback para POC ou saída da VA com breakout confirmado
- SL: `atr_dynamic` (2.5x ATR)
- TP: `runner_expansive` com trailing `momentum_based`
- Pyramiding habilitado (STANDARD+)
- Leverage máximo do regime

### MEAN_REVERSION (Ranging Low Vol)

- `setup_quality ≥ 0.88` obrigatório
- Entradas nas extremidades do range com RSI extremo + VPIN < 0.30
- SL: `atr_tight` (1.5x ATR) — stop apertado
- TP: `partial_conservative` — realizar rápido (T1 em 1.0 RR, T2 em 1.5 RR)
- **Sem runner** — mercado lateral não sustenta
- Leverage máximo 3x
- Trades menores, mais frequentes = accumula mais operações

### MEAN_REVERSION_SCALP (Ranging High Vol)

- Mesmo que MEAN_REVERSION mas entradas ainda menores
- SL: `fixed_tight`
- TP: `conservative_fixed` (apenas T1 em 1.0 RR)
- Cooldown reduzido para permitir frequência alta

### DEFENSIVE (Risk Off / Alta Volatilidade)

- Apenas entradas SHORT com confluência muito alta (tier ≥ 6)
- SL apertado, TP rápido
- Sem pyramiding, sem runner

### NEWS_TRADE (Evento como Arma)

- Ver seção 14 para detalhes completos
- Ativado pelo `OpportunityWorker` com `opportunity_score > 60`
- Estratégia distinta de "pausar e esperar"

### TREND_FOLLOW_AGGRESSIVE (Trending + Tier 8-9)

- Entrada com tranche + pyramiding máximo
- Trailing `momentum_based` com espaço maior
- Runner alvo: 9–12 RR

---

## 13. GESTÃO DE POSIÇÕES — ARSENAL COMPLETO

### Hierarquia de Decisões do Position Manager

```
NOVA VELA → Position Manager avalia cada posição aberta:

1. FECHAR TOTAL? (ordem de prioridade)
   a. Regime mudou para VOLATILE_PANIC
   b. Daily drawdown ≥ 3%
   c. ML + ORACLE concordam na inversão de direção
   d. exhaustion_prob > 78% E lucro > 0.3%
   e. reversal_risk > 72% E fake_breakout_risk > 65% E lucro > 0.2%
   f. Time-exit expirado

2. FECHAR PARCIAL (50%)?
   a. exhaustion_prob > 55% E lucro > 0.5% E ainda não fez parcial

3. MOVER SL PARA BREAKEVEN?
   a. lucro ≥ 1.0 × sl_distance E SL ainda não está no BE

4. ATUALIZAR TRAILING?
   a. SL no BE: ativar trailing mode do tier
   b. Trailing ativo: recalcular com nova vela

5. PYRAMIDAR?
   a. Checar condições do Pyramiding Engine

6. MANTER
```

### Trailing Stop Progressivo

```
Breakeven atingido (lucro = 1:1 RR):
  → SL para entry (breakeven)

A cada 0.3% adicional de lucro (BTC):
  → SL avança 0.2% (trava 67% do lucro incremental)

Momentum_based em tier 8-9:
  → Momentum > 75: trailing = 3.5x ATR (espaço para respirar)
  → Momentum 55-75: trailing = 2.5x ATR
  → Momentum < 55: trailing = 1.5x ATR (aperta)
  → exhaustion > 65: trailing *= 0.65 (aperta muito)
```

---

## 14. SISTEMA DE NOTÍCIAS E EVENTOS COMO ARMA

### Princípio

A maioria dos sistemas "pausa" em eventos macro por medo. O ARES **analisa** o evento e decide: é oportunidade ou risco?

### Fluxo de Notícia

```
1. news_task (15m) coleta CryptoPanic + CoinDesk + Reddit
2. news_scorer_task calcula:
   - VADER score (offline, < 5ms)
   - Keyword boost (ETF/institutional/halving = bullish; hack/ban/crash = bearish)
   - Top-3 notícias com impact > 0.7 → Claude Haiku (~300ms, paralelo)
   - Publica: news_impact_score, news_sentiment, news_catalyst_near, top_headlines

3. economic_calendar_task (4h) publica eventos próximos (FOMC, CPI, NFP, etc.)

4. OpportunityWorker avalia:
   - Tipo de evento (surpresa? alinhado com tendência?)
   - Opportunity score (0–100)
   - trade_direction (with_momentum / against_panic / wait / avoid)
   - urgency (none / low / medium / high)

5. Fusion Engine aplica:
   - Se opportunity_score > 70 em NEWS_EVENT: bônus +8 no context modifier
   - Se opportunity_score < 50 E notícia < 30min: penalidade (bloqueia)

6. Tier Engine:
   - Strategy mode → "NEWS_TRADE"

7. Executor:
   - NEWS_TRADE mode: entrada rápida sem tranche, SL largo, TP T1 rápido + runner
   - Time-exit máximo: 4h
```

### Exemplos de Decisão

| Evento | Opportunity Score | Decisão |
|---|---|---|
| CPI abaixo do esperado (bullish para crypto) | 78 | NEWS_TRADE LONG |
| Fed confirma pivot esperado | 71 | NEWS_TRADE LONG (amplifica tendência) |
| FOMC hawkish surpresa | 18 | Bloqueia trading 2h |
| Hack em exchange menor | 25 | Bloqueia, SHORT se tier ≥ 7 |
| Grandes ETF flows IBIT (>$1B/dia) | 82 | Boost no sinal existente (+8) |
| Dados de emprego mistos | 42 | Aguarda direção (5-15min) |

---

## 15. BANCO DE DADOS E OBSERVABILIDADE

### PostgreSQL/TimescaleDB — Tabelas Principais

```sql
-- Hypertables (time-series)
CREATE TABLE ohlcv (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT, timeframe TEXT,
    open DOUBLE PRECISION, high DOUBLE PRECISION,
    low DOUBLE PRECISION, close DOUBLE PRECISION,
    volume DOUBLE PRECISION
);
SELECT create_hypertable('ohlcv', 'time');

-- Trades (45+ colunas)
CREATE TABLE trades (
    id UUID PRIMARY KEY, signal_id UUID,
    symbol TEXT, direction TEXT,
    entry_price DOUBLE PRECISION, exit_price DOUBLE PRECISION,
    sl DOUBLE PRECISION, tp1 DOUBLE PRECISION, tp2 DOUBLE PRECISION, runner_tp DOUBLE PRECISION,
    lot_size DOUBLE PRECISION, pnl_usdt DOUBLE PRECISION, pnl_pct DOUBLE PRECISION,
    tier INT, signal_quality TEXT, strategy_mode TEXT,
    regime_at_entry TEXT, movement_energy_at_entry DOUBLE PRECISION,
    poc_entry_quality TEXT, vpin_at_entry DOUBLE PRECISION,
    news_impact_at_entry DOUBLE PRECISION, opportunity_score_at_entry DOUBLE PRECISION,
    deribit_pc_at_entry DOUBLE PRECISION, funding_rate_at_entry DOUBLE PRECISION,
    conflict_score_at_entry DOUBLE PRECISION, btc_eth_corr_at_entry DOUBLE PRECISION,
    entropy_state_at_entry TEXT, ensemble_agreement_at_entry DOUBLE PRECISION,
    capital_profile TEXT, tranche_split BOOLEAN, tranche2_executed BOOLEAN,
    pyramids_count INT, shadow_pnl_pct DOUBLE PRECISION,
    session_at_entry TEXT, economic_event_near BOOLEAN,
    hardcoded_rules_applied TEXT[],
    prompt_versions JSONB,
    entry_time TIMESTAMPTZ, exit_time TIMESTAMPTZ,
    status TEXT, exit_reason TEXT
);

-- Loss Autopsy
CREATE TABLE loss_autopsy (
    id UUID PRIMARY KEY, trade_id UUID,
    flag_vpin_high BOOLEAN, flag_funding_extreme BOOLEAN,
    flag_circuit_breaker BOOLEAN, flag_drift_high BOOLEAN,
    flag_deribit_diverge BOOLEAN, flag_conflict_high BOOLEAN,
    flag_news_not_evaluated BOOLEAN, flag_polymarket_diverge BOOLEAN,
    flags_total INT, pattern_hash TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Hardcoded Rules (geradas pelo Auditor, aprovadas pelo humano)
CREATE TABLE hardcoded_rules (
    id UUID PRIMARY KEY, rule_name TEXT UNIQUE,
    pattern_description TEXT, trigger_condition JSONB,
    accuracy_pct DOUBLE PRECISION, occurrence_count INT,
    active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ, approved_by TEXT, approved_at TIMESTAMPTZ
);
```

### Views Analíticas

```sql
-- Performance por regime
CREATE VIEW performance_by_regime AS
SELECT regime_at_entry, COUNT(*), AVG(pnl_pct),
       SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END)::float/COUNT(*) as win_rate
FROM trades WHERE status = 'closed' GROUP BY regime_at_entry;

-- Shadow vs Live (detecta degradação)
CREATE VIEW shadow_vs_live AS
SELECT DATE_TRUNC('week', entry_time) as week,
       AVG(pnl_pct - shadow_pnl_pct) as slippage_cost,
       COUNT(*) as trades
FROM trades WHERE shadow_pnl_pct IS NOT NULL GROUP BY 1 ORDER BY 1 DESC;

-- Padrões de falha
CREATE VIEW loss_autopsy_patterns AS
SELECT pattern_hash, COUNT(*) as occurrences,
       AVG(flags_total) as avg_flags
FROM loss_autopsy GROUP BY pattern_hash
HAVING COUNT(*) >= 10 ORDER BY 2 DESC;
```

### 4 Dashboards Grafana

**ares_main**: PnL acumulado, trades ativos, heartbeats (cores), regime atual, Tier médio, session state, latência por componente, Oracle Box worker stats.

**ares_protection**: Daily/Weekly drawdown (barômetro), Tier decay histórico, Safe Mode ativações, validações bloqueadas (por tipo), Consecutive losses tracker.

**ares_oracle**: Performance por worker, Drift alerts por modelo, Entropy Score histórico, Cache hit rate, Credibility tracker por modelo/worker.

**ares_regime**: PnL por regime (heatmap), Oportunidades de notícia capturadas vs perdidas, News Trade performance, Correlações BTC-ETH-SOL, Volume Profile POC effectiveness.

### Alertas Telegram

| Evento | Urgência |
|---|---|
| Trade executado (tier, direção, size) | Normal |
| Tranche 2 executada | Normal |
| Trade fechado com loss + flags da autopsia | Alta |
| NEWS_TRADE ativado (opportunity_score X) | Alta |
| Evento macro em <2h (não NEWS_TRADE) | Alta |
| Nova regra hardcoded proposta | Alta |
| Daily drawdown >3% | Alta |
| Daily drawdown >5% (suspensão) | Crítico |
| Safety State: Tactical | Crítico |
| Safety State: Failsafe | Crítico |
| Oracle Drift detectado (modelo, worker) | Crítico |
| Redis offline | Crítico |
| Regime VOLATILE_PANIC ativado | Crítico |

---

## 16. GESTÃO DE FALHAS E DEGRADAÇÃO GRACIOSA

```
Pyth offline          → Chainlink assume primário                 nenhum impacto
Chainlink offline     → Pyth assume primário                      nenhum impacto
Ambos offline         → Bybit price + alerta                      size -50%
Deribit offline       → Desativa P/C veto                         continua
Coinglass offline     → Apenas Bybit funding                      continua
News offline          → news_impact = 0 neutro                    continua
OpportunityWorker off → NEWS_EVENT = pausa (default conservador)  continua
Economic calendar off → Desativa bloqueios de evento              continua
gRPC offline          → Fallback Redis automático                 delay ~5s
Redis offline         → Rust lê /dev/shm/ares_state.json          Modo Tático
Oracle Box timeout    → sinal neutro se >150ms                    ciclo pulado
ML Engine lento       → sinal neutro se >150ms                    ciclo pulado
Auditor offline       → Sem aprendizado novo                      continua
ChromaDB offline      → Sem RAG histórico                         continua
Hermes online >60s    → Safety: Tactical                          scalps conserv.
Hermes online >300s   → Safety: Failsafe                          mantém posições
Bybit offline         → Safety: Panic — cancelar TUDO             parado
```

### /dev/shm/ares_state.json (Modo Tático)

```json
{
    "macro_trend": "BULLISH",
    "regime": "TRENDING_UP_STRONG",
    "max_leverage": 6,
    "session": "london",
    "pause_active": false,
    "failsafe_enabled": false,
    "capital_profile": "STANDARD",
    "written_at_ms": 1748000000000,
    "version": 47
}
```

---

## 17. STACK TECNOLÓGICA COMPLETA

```yaml
# Linguagens
rust:           "1.82+"       # Data Engine + Executor (performance crítica)
python:         "3.12"        # ML Engine + Oracle Box + Fusion + Tier + Auditor

# Comunicação
redis:          "7.x"         # Streams + Hashes + Pub/Sub
grpc:           "tonic (Rust) + grpcio (Python)"
protobuf:       "3.x"

# Banco de Dados
postgresql:     "16 + TimescaleDB 2.x"
sqlalchemy:     "2.0 async"
chromadb:       "0.5+"        # RAG para memória de trades

# LLM APIs (Oracle Box)
openai:         "GPT-4o, GPT-4o-mini"
anthropic:      "Claude Sonnet 4.6, Claude Haiku 4.5"
google:         "Gemini 2.0 Flash"
openrouter:     "Qwen-72B, DeepSeek-V3"

# ML Engine
xgboost:        ">=2.0"
lightgbm:       ">=4.0"
scikit-learn:   ">=1.4"
hmmlearn:       ">=0.3"
filterpy:       ">=1.4"       # Kalman Filter
optuna:         ">=3.0"       # Bayesian otimização
ta-lib:         ">=0.4"
numpy/pandas/scipy: "latest"

# Rust Crates (Data Engine + Executor)
tokio:          "1.x"         # async runtime
serde_json:     "1.x"
reqwest:        "0.12"
quick_xml:      "0.36"
pyth-sdk-rs:    "latest"      # Pyth oracle oficial
alloy:          "0.3"         # Ethereum/Chainlink
tonic:          "0.12"        # gRPC
redis:          "0.25"
sqlx:           "0.8"

# Observabilidade
grafana:        "latest"
prometheus:     "latest"
structlog:      "Python"
tracing:        "Rust"

# Infra
docker:         "24+"
docker-compose: "2.x"
ubuntu:         "24.04 LTS"
ntp/chrony:     "obrigatório — timestamps críticos"
```

---

## 18. ESTRUTURA DE PASTAS

```
ares-trading-system/
│
├── crates/                        # Código Rust
│   ├── data_engine/
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── tasks/
│   │   │   │   ├── websocket.rs
│   │   │   │   ├── oracles/       # uma task por oráculo
│   │   │   │   ├── microstructure.rs
│   │   │   │   └── derived.rs
│   │   │   ├── oracle_sanity.rs
│   │   │   ├── news_scorer.rs
│   │   │   ├── grpc_server.rs
│   │   │   └── redis_writer.rs
│   │   └── Cargo.toml
│   │
│   ├── executor/
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── safety/            # state machine
│   │   │   ├── validation/        # 18 validações
│   │   │   ├── risk/              # risk engine
│   │   │   ├── sl/                # 8 modos de SL
│   │   │   ├── tp/                # 8 modos de TP
│   │   │   ├── trailing/          # 4 modos
│   │   │   ├── entry/             # tranche entry
│   │   │   ├── position/          # position manager
│   │   │   ├── pyramiding/
│   │   │   ├── news_trade/        # news trade engine
│   │   │   ├── shadow/            # shadow executor
│   │   │   ├── bybit/             # Bybit API client
│   │   │   └── shm/               # /dev/shm reader
│   │   └── Cargo.toml
│   │
│   └── proto/
│       └── collector.proto
│
├── services/                      # Código Python
│   │
│   ├── ml_engine/
│   │   ├── features.py            # 120+ features
│   │   ├── ensemble.py            # XGB + LGB + RF
│   │   ├── regime_detector.py     # HMM 8 estados
│   │   ├── kalman_filter.py
│   │   ├── volume_profile.py      # POC, VA, poc_entry_quality
│   │   ├── signal_builder.py      # monta MLSignal
│   │   ├── news_scorer.py         # VADER + keywords + Haiku
│   │   ├── guardrails.py          # publica regime_guardrails
│   │   ├── models/                # modelos treinados (joblib)
│   │   ├── api/                   # FastAPI /signal
│   │   └── training/              # scripts de treino offline
│   │
│   ├── oracle_box/
│   │   ├── core/
│   │   │   ├── orchestrator.py
│   │   │   ├── entropy_engine.py
│   │   │   ├── cache_manager.py
│   │   │   ├── safe_mode.py
│   │   │   ├── drift_detector.py
│   │   │   └── credibility_tracker.py
│   │   ├── prompts/               # HARDCODED — nunca muda em runtime
│   │   │   ├── trend.prompt       # v1.0
│   │   │   ├── momentum.prompt    # v1.0
│   │   │   ├── regime.prompt      # v1.0
│   │   │   ├── reversal.prompt    # v1.0
│   │   │   ├── news.prompt        # v1.0
│   │   │   ├── sentiment.prompt   # v1.0
│   │   │   ├── flow.prompt        # v1.0
│   │   │   └── opportunity.prompt # v1.0
│   │   ├── workers/               # 8 workers
│   │   ├── providers/             # 5 providers + router
│   │   ├── validators/            # 5 camadas
│   │   └── api/                   # FastAPI /analyze
│   │
│   ├── fusion/
│   │   ├── fusion_engine.py       # pesos por regime
│   │   ├── context_modifiers.py
│   │   ├── coherence_check.py
│   │   ├── news_opportunity.py    # lógica de oportunidade de notícia
│   │   └── models.py
│   │
│   ├── tier/
│   │   ├── tier_engine.py
│   │   ├── decay_engine.py
│   │   ├── capital_profile.py
│   │   ├── strategy_selector.py
│   │   ├── signal_builder.py      # monta AresSignal final
│   │   └── config/
│   │       ├── tiers.yaml         # perfis 0–9
│   │       └── capital_profiles.yaml
│   │
│   └── auditor/
│       ├── analyzer.py            # Hermes-Lite via Claude Sonnet
│       ├── autopsy.py             # autopsia programática < 100ms
│       ├── pattern_detector.py    # detecta padrões em autopsias
│       ├── rule_proposer.py       # propõe regras hardcoded
│       ├── replay_engine.py
│       └── report_generator.py
│
├── shared/
│   ├── models/
│   │   ├── ares_signal.py         # AresSignal — contrato central
│   │   ├── market_snapshot.py     # MarketSnapshot
│   │   ├── ml_signal.py           # MLSignal
│   │   └── trade_record.py
│   ├── database.py                # PostgreSQL async
│   ├── redis_client.py
│   ├── chromadb_client.py
│   └── logger.py
│
├── scripts/
│   ├── init_db.sql
│   ├── rag_bootstrap.py           # pré-popula ChromaDB com histórico
│   ├── health_check.sh
│   ├── install_systemd.sh
│   └── deploy.sh
│
├── docker-compose.yml
├── .env.example
└── Cargo.workspace.toml
```

---

## 19. VARIÁVEIS DE AMBIENTE (.env)

```bash
# EXCHANGE
BYBIT_API_KEY=
BYBIT_API_SECRET=
BYBIT_TESTNET=true              # SEMPRE true para começar
BINANCE_API_KEY=
BINANCE_API_SECRET=

# ORÁCULOS DE PREÇO
PYTH_HERMES_URL=https://hermes.pyth.network
ALCHEMY_RPC_URL=https://eth-mainnet.g.alchemy.com/v2/YOUR_KEY
CHAINLINK_WARN_PCT=0.5
CHAINLINK_BLOCK_PCT=1.0

# ORÁCULOS DE SENTIMENTO (muitos sem key)
DERIBIT_API_URL=https://www.deribit.com/api/v2/public
COINGLASS_API_URL=https://open-api.coinglass.com/public/v2
GLASSNODE_API_KEY=              # free tier
CRYPTOQUANT_API_KEY=            # free tier
ALPHA_VANTAGE_API_KEY=
WHALE_ALERT_API_KEY=
CRYPTOPANIC_API_KEY=

# LLM — ORACLE BOX
OPENAI_API_KEY=
ANTHROPIC_API_KEY=
GOOGLE_API_KEY=
OPENROUTER_API_KEY=
LLM_TIMEOUT_MS=2500
LLM_TEMPERATURE=0.0
LLM_MAX_TOKENS=150

# BANCO
DB_PASSWORD=
DATABASE_URL=postgresql://ares:${DB_PASSWORD}@timescaledb:5432/aresdb
REDIS_URL=redis://redis:6379/0
CHROMADB_URL=http://chromadb:8000

# gRPC
GRPC_DATA_ENGINE_PORT=50051
GRPC_EXECUTOR_PORT=50052

# ML ENGINE
ML_ENGINE_PORT=8000
ML_MIN_CONFIDENCE=0.65
ML_RETRAIN_INTERVAL_DAYS=14

# CAPITAL
ACCOUNT_BALANCE_USDT=           # preenchido manualmente ou via API
CAPITAL_PROFILE=STANDARD        # MICRO | SMALL | STANDARD | ADVANCED

# GUARDRAILS
MAX_DAILY_DRAWDOWN_PCT=5.0
MAX_WEEKLY_DRAWDOWN_PCT=10.0
MIN_RR_RATIO=2.0
MAX_CONCURRENT_RISK_PCT=2.0

# TRADING
TRADING_SYMBOLS=BTCUSDT,ETHUSDT
BYBIT_PAPER_TRADING=true
SHADOW_TRADING_ENABLED=true

# SESSÃO
SESSION_PAUSE_FUNDING_RESET=true
SESSION_PAUSE_FOMC=true
SESSION_PAUSE_WEEKLY_CLOSE=true

# AUDITOR
AUDITOR_BATCH_HOUR=3            # roda às 3h UTC
AUDITOR_MIN_AUTOPSY_FOR_RULE=20
AUDITOR_MIN_ACCURACY_FOR_RULE=0.78

# ALERTAS
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
GRAFANA_PASSWORD=
```

---

## 20. FASES DE IMPLEMENTAÇÃO

### FASE 1 — Fundação (Semanas 1–4)

```
[ ] Rust Data Engine:
    - WebSocket Binance + Bybit
    - 4 oráculos críticos: Pyth, Chainlink, Fear&Greed, Funding
    - Microestrutura básica (VPIN, Aggressor)
    - Redis + TimescaleDB básico

[ ] ML Engine:
    - Feature builder (50 features iniciais)
    - Ensemble XGBoost + LightGBM
    - HMM básico (5 estados)
    - 5 regimes ativos (sem NEWS_EVENT ainda)

[ ] Oracle Box:
    - 4 workers (Trend, Momentum, Regime, Reversal)
    - 2 providers (GPT-4o, Claude Sonnet)
    - Validation Pipeline (3 camadas)
    - Cache fingerprint básico

[ ] Fusion Engine: pesos fixos, sem context modifiers
[ ] Tier Engine: Tiers 0–6, sem capital profiles
[ ] Executor: Signal Interpreter + Risk + SL + TP simples + Protection

META: Sistema rodando em paper trading com BTC
```

### FASE 2 — Sistema Completo (Semanas 5–10)

```
[ ] Rust Data Engine: todos os 12 oráculos, news_scorer, todos os derivados
[ ] ML Engine: 120+ features, 8 regimes, Kalman, Volume Profile, Movement Energy
[ ] Oracle Box: 8 workers completos, 5 providers, Entropy Engine, Drift Detector
[ ] Fusion Engine: pesos por regime + todos context modifiers + coherence check
[ ] Tier Engine: Tiers 0–9 + decay + capital profiles + strategy modes
[ ] Executor: Trailing completo (4 modos), Position Manager, Tranche Entry, Pyramiding
[ ] News Trade Engine: OpportunityWorker + NEWS_TRADE strategy
[ ] Shadow Trading paralelo
[ ] Auditor: autopsia programática + Hermes-Lite batch

META: Backtests históricos com todos os regimes. Validação de NEWS_TRADE.
```

### FASE 3 — Produção (Semanas 11–16)

```
[ ] ChromaDB RAG + rag_bootstrap.py
[ ] Model Drift Detector ativo
[ ] Credibility Tracker por modelo
[ ] Replay Engine completo
[ ] Hardcoded Rules pipeline (proposta → aprovação → deploy)
[ ] 4 dashboards Grafana completos
[ ] Chaos testing (derrubar cada componente)
[ ] Cobertura de testes > 80%

META: Produção com capital real pequeno (capital profile MICRO ou SMALL)
```

### Métricas para Avançar para Produção

| Métrica | Threshold |
|---|---|
| Win Rate | > 54% |
| Profit Factor | > 1.4 |
| Sharpe Ratio | > 1.2 |
| Max Drawdown (paper) | < 10% |
| Uptime | > 99.5% |
| Shadow vs Live divergência | < 0.15% |
| NEWS_TRADE win rate | > 50% (mínimo 10 trades) |
| Modo Tático testado | ≥ 2 vezes com recovery limpa |

---

## 21. PROMPTS PARA O AGENTE NO IDE

Use estes prompts em sequência em Claude Code, Antigravity ou Cursor. Cada prompt é autossuficiente.

---

### Prompt 1 — Rust Data Engine

```
Crie o ARES DATA ENGINE em Rust — binário tokio responsável por coletar e distribuir dados de mercado em tempo real.

RESPONSABILIDADE EXCLUSIVA: coletar, normalizar e publicar dados. Não analisa. Não decide.

TASKS TOKIO (independentes — falha em uma não derruba o processo):

WebSocket:
- binance_ws: OHLCV M1/M5/M15, trades tick-by-tick, order book top 20 — reconexão automática exponential backoff
- bybit_ws: funding rate live, OI delta, liquidations

Oráculos HTTP (periodicidade):
- pyth (3s): SDK pyth-sdk-rs, BTC/ETH/SOL price feeds
- chainlink (30s): alloy-rs, Ethereum mainnet price feeds
- deribit (5m): REST GET put/call ratio e IV 30d
- coinglass (5m): funding multi-exchange
- fear_greed (1h): alternative.me
- macro (1h): Yahoo Finance — DXY, SPY, VIX, GLD via HTTP direto
- glassnode (1h): NUPL, exchange netflow
- cryptoquant (1h): exchange reserve, miner flow
- etf_flows (4h): Alpha Vantage IBIT+FBTC
- whale_alert (15m): REST API
- news (15m): CryptoPanic + CoinDesk RSS (reqwest + quick_xml) + Reddit top posts
- calendar (4h): ForexFactory RSS + datas FOMC/CPI/NFP hardcoded

Microestrutura (5s):
- VPIN por símbolo (bucket_size: BTC=$100k, ETH=$50k, SOL=$15k)
- Aggressor ratio (taker buy/(buy+sell) no último minuto)
- Book Delta (bid - ask volume, top 5 levels)
- Absorption Score
- Movement Energy = atr_percentile_rank_20 * volume_ratio_vs_avg20

Derivados (30s a 1m):
- conflict_score = abs(ml_signal - flow_signal) — lido do Redis
- session_state = UTC → Asian/London/NY/Overlap/Off
- funding_countdown = segundos até próximo reset
- oracle_sanity: |Bybit-Pyth| e |Bybit-Chainlink| → OracleStatus enum

Infra:
- gRPC server (CollectorData proto — GetLatestOHLCV, GetMicrostructure, GetOracleSnapshot, StreamTicks)
- db_writer: flush para TimescaleDB batch a cada 1s
- redis_writer: atualiza streams/hashes com TTL corretos (ver lista de Redis Keys)
- heartbeat: publica hermes:data_engine:heartbeat TTL 10s

REDIS KEYS A PUBLICAR:
- hermes:market_data (Stream TTL 30s)
- hermes:microstructure:{sym} (Hash TTL 10s)
- hermes:oracle_snapshot (Hash TTL 10s)
- hermes:news_raw (Stream TTL 2h)
- hermes:session_state (Hash TTL 1m)
- hermes:economic_calendar (Hash TTL 4h)
- hermes:funding_timing (Hash TTL 1m)

ORACLE SANITY:
- |Bybit-Pyth| > 0.5% = alerta; > 1.0% = bloqueia execução
- chainlink_dev_gradient_10m publicado como feature ML
- Fallback automático: Pyth off → Chainlink assume; ambos off → size -50% + alerta crítico

STACK: Rust 1.82+, tokio, serde_json, reqwest, quick_xml, pyth-sdk-rs, alloy, tonic (gRPC), redis-rs, sqlx (TimescaleDB)

Estrutura de pastas: crates/data_engine/src/
Inclua Cargo.toml com todas as dependências.
Inclua proto/collector.proto.
```

---

### Prompt 2 — ML Engine (Python)

```
Crie o ARES ML ENGINE em Python 3.12 — motor matemático determinístico para análise de mercado.

REGRA ABSOLUTA: nenhum LLM, nenhuma chamada de API de IA aqui.

COMPONENTES:

1. features.py — FeatureBuilder
   Build 120+ features a partir do MarketSnapshot:
   - Tendência (25): EMAs 9/21/50/200 e slopes, ADX+slope, DI spread, Ichimoku, Donchian position, structure_score, price_vs_vwap, poc_distance, inside_value_area, breakout_from_va, ema_alignment_score
   - Volatilidade (15): ATR 14 normalizado, ATR vs avg 14/50, BB width/position, HV 20/50, movement_energy = atr_percentile_rank_20 * volume_ratio_vs_avg20
   - Momentum (20): RSI 14 + slope + divergence + extreme, MACD hist + slope + cross, Stoch K/D + cross, CCI, MFI, ROC, momentum_composite
   - Volume e Fluxo (15): volume_ratio, volume_delta (taker buy ratio), OBV slope, VWAP distance
   - Microestrutura (8): VPIN, aggressor_ratio, book_delta, absorption_score, conflict_score
   - CEX e Derivativos (10): funding_rate + extreme flag, OI delta, L/S ratio, taker_buy_ratio, Deribit P/C + IV 30d
   - On-Chain (6): NUPL, exchange_netflow, whale_inflow_score, ETF flow score
   - Sentimento e Macro (7): fear_greed_norm, news_impact_score, news_sentiment_score, VIX, SPY trend, DXY trend
   - Correlações (8): BTC-ETH corr 1h/4h, ETH/BTC slope, SOL beta, chainlink_dev_gradient
   - Contexto (6): session_quality, news_proximity, etc.

2. ensemble.py — AresEnsemble
   XGBoost + LightGBM + RandomForest com pesos dinâmicos por regime:
   - TRENDING: XGB 40%, LGB 35%, RF 25%
   - RANGING: XGB 25%, LGB 30%, RF 45%
   - NEWS_EVENT: XGB 45%, LGB 35%, RF 20%
   - VOLATILE_PANIC: bloqueia (0%)
   Saída: direction (BUY/SELL/HOLD), direction_score, direction_confidence, ensemble_agreement

3. regime_detector.py — HMM 8 estados (hmmlearn)
   Estados: TRENDING_UP_STRONG, TRENDING_DOWN_STRONG, RANGING_LOW_VOL, RANGING_HIGH_VOL, RISK_ON, RISK_OFF, NEWS_EVENT, VOLATILE_PANIC
   Saída: regime, regime_confidence, hmm_state (int 0–7)

4. kalman_filter.py — suavização de tendência (filterpy)

5. volume_profile.py — POC, VA high/low, poc_strength, inside_value_area, breakout_from_va, poc_entry_quality

6. news_scorer.py
   - VADER score offline (vader-lexicon, < 5ms)
   - Keyword boost: ETF/institutional/halving = +bullish; hack/ban/crash = +bearish
   - Top-3 com impact > 0.7 → Claude Haiku para classificação (~300ms, asyncio.gather)
   - Publica news_impact_score, news_sentiment, news_catalyst_near

7. guardrails.py — publica REGIME_GUARDRAILS no Redis (Hash TTL 15m)
   RANGING_LOW_VOL: max_lev=3, max_size=1.0%, require_quality=0.88
   VOLATILE_PANIC: bloqueia tudo
   (ver tabela completa no blueprint)

8. signal_builder.py — monta e publica MLSignal completo (Stream hermes:ml_signals TTL 5m)

9. api/main.py — FastAPI POST /signal, GET /regime, POST /retrain, GET /health

MODELOS: treinados offline com scripts em training/
Backpressure: asyncio.Queue(maxsize=1), LIFO, timeout 150ms → sinal neutro

STACK: Python 3.12, FastAPI, XGBoost>=2.0, LightGBM>=4.0, scikit-learn, hmmlearn, filterpy, optuna, ta-lib, numpy, pandas, scipy, vaderSentiment, anthropic
```

---

### Prompt 3 — Oracle Box (Python)

```
Crie a ARES ORACLE BOX em Python 3.12 — Motor de Inferência Contextual com LLMs controlados.

FILOSOFIA: LLMs são sensores probabilísticos, não agentes. Nunca sugerem ação. Nunca calculam. Apenas classificam contexto em JSON estruturado.

8 WORKERS ESPECIALIZADOS:
TrendWorker     → GPT-4o (fallback: Qwen-72B)
MomentumWorker  → Qwen-72B (fallback: DeepSeek-V3)
RegimeWorker    → Claude Sonnet (fallback: GPT-4o-mini)
ReversalWorker  → DeepSeek-V3 (fallback: Qwen-72B)
NewsWorker      → Gemini 2.0 Flash (fallback: GPT-4o)
SentimentWorker → Claude Sonnet (fallback: Gemini 2.0)
FlowWorker      → GPT-4o (fallback: Qwen-72B)
OpportunityWorker → Claude Haiku (fallback: GPT-4o-mini)

TODOS OS PROMPTS SÃO HARDCODED em prompts/*.prompt com 4 camadas:
  Camada 1: Identidade (nome, função única, isolamento completo)
  Camada 2: Proibições Absolutas (NUNCA BUY/SELL, NUNCA texto fora do JSON)
  Camada 3: 3 few-shot permanentes (bullish forte, bearish/reversão, neutro)
  Camada 4: Schema obrigatório com ranges explícitos

SCHEMAS DOS WORKERS:
- trend:      {trend_score:0-100, direction:"bullish|bearish|neutral", exhaustion:0-100, confidence:0-100}
- momentum:   {momentum_score:0-100, acceleration:0-100, deceleration_risk:0-100, confidence:0-100}
- regime:     {regime:"TRENDING_UP_STRONG|...|VOLATILE_PANIC", regime_confidence:0-100, stability:0-100}
- reversal:   {reversal_risk:0-100, fake_breakout_risk:0-100, exhaustion_probability:0-100, confidence:0-100}
- news:       {macro_bias:"risk_on|risk_off|neutral", news_impact:0-100, uncertainty:0-100, confidence:0-100}
- sentiment:  {sentiment_score:0-100, sentiment_state:"euphoria|optimistic|neutral|fearful|panic", contrarian_signal:0-100, confidence:0-100}
- flow:       {institutional_flow:0-100, smart_money_direction:"accumulation|neutral|distribution", funding_risk:0-100, confidence:0-100}
- opportunity:{opportunity_score:0-100, event_type:"macro_catalyst_bullish|...|avoid", trade_direction:"with_momentum|against_panic|wait_for_direction|avoid", urgency:"none|low|medium|high", confidence:0-100}

CONFIGURAÇÕES GLOBAIS LLM: temperature=0.0, max_tokens=150, timeout=2.5s, retry_max=2, retry_delay=0.3s

ROTEAMENTO POR TIER:
- Tier 0-3: só fallback (economiza custo)
- Tier 4-6: modelo primário
- Tier 7-9: primário + validador silencioso (ensemble 2 modelos)

VALIDATION PIPELINE (5 camadas em ordem):
1. JSON válido           → DESCARTA se inválido
2. Schema presente       → DESCARTA se faltam campos
3. Range 0-100           → DESCARTA se fora do range
4. Coherence validator   → PENALIZA confidence (regras específicas por worker)
5. Anomaly detector      → KS test contra histórico (penaliza outliers)

ENTROPY ENGINE:
- Mede contradição entre os 8 workers (conf std + directional std)
- entropy_state: unanimous/aligned/mixed/divergent/chaotic
- tier_penalty: 0/0/-1/-2/-4

CACHE FINGERPRINT:
- Hash inclui features técnicas quantizadas + market_state (session, spread, regime, macro_bias)
- Mesmo setup gráfico em sessão diferente = diferente fingerprint
- TTL: 90s

MODEL DRIFT DETECTOR (Kolmogorov-Smirnov):
- Compara distribuição recente (20 amostras) vs baseline histórico (200 amostras)
- p_value < 0.05 = drift detectado → alerta Telegram + weight_multiplier reduzido

CREDIBILITY TRACKER:
- Rastreia acertos por modelo/worker (janela 50 trades)
- 50% acerto = 0.6x | 75% = 1.0x | 90% = 1.2x | 95%+ = 1.3x

SAFE MODE (cap tier 3):
- api_error_rate > 30% | entropy_score > 65 | news_impact > 85
- daily_drawdown > 2.5% | consecutive_losses >= 5 | upcoming_high_impact < 10min
- spread_multiplier > 3.0 | consensus_divergence > 40%

API: FastAPI POST /analyze (recebe MarketSnapshot, retorna OracleSignals completo)

STACK: Python 3.12, FastAPI, Pydantic v2, AsyncIO, OpenAI, Anthropic, Google GenAI, httpx (OpenRouter), Redis, structlog
```

---

### Prompt 4 — Fusion Engine + Tier Engine + AresSignal Builder

```
Crie o FUSION ENGINE, TIER ENGINE e ARESSIGNAL BUILDER em Python 3.12.

FUSION ENGINE:
Recebe MLSignal + OracleSignals + EntropyResult + context dict.
Pondera por regime com pesos dinâmicos (8 regimes, pesos distintos por regime).

Regimes e foco dos pesos:
- TRENDING_UP/DOWN_STRONG: ml_direction_score, trend_score, momentum_score, movement_energy, institutional_flow
- RANGING_LOW_VOL: stability (alto), reversal_risk (negativo alto), regime_confidence
- RANGING_HIGH_VOL: stability, reversal_risk muito negativo, ml_risk_score negativo
- RISK_ON: institutional_flow, trend_score, momentum_score, sentiment_score
- RISK_OFF: reversal_risk negativo, stability, sentiment_contrarian (oportunidade em pânico)
- NEWS_EVENT: opportunity_score (lidera, +0.30), news_impact (negativo), ml_direction_score
- VOLATILE_PANIC: _block=True (retorna FusionResult com blocked=True)

Context Modifiers (14 condições determinísticas, sem LLM):
Bônus: london_ny_overlap (+7), london (+3), high_ensemble_agreement (+4), movement_energy_high (+5), poc_near_breakout (+4), news_opportunity_high (+8)
Penalidades: spread_wide (-10), spread_very_wide (-22), drawdown 1/2/3% (-8/-18/-35), losses 2/3/4/5+ (-8/-16/-28/-45), news_risky 30/15/5min (-12/-22/-40), session asian (-5), session off (-15), funding_extreme (-12), deribit_pc_warning (-8), deribit_pc_veto (-25), low_movement_energy (-10)

ML ↔ ORACLE Coherence Check: +5 se concordam, -10 se divergem, 0 se ML=HOLD

Entropy penalty: unanimous/aligned=0, mixed=-5, divergent=-12, chaotic=-30

Saída: FusionResult com market_quality_score (0–100), base_score, context_modifier, entropy_penalty, coherence_adj, fusion_regime, blocked, block_reason

TIER ENGINE:
Score → Tier (thresholds: <20=0, <30=1, <40=2, <50=3, <60=4, <70=5, <80=6, <88=7, <94=8, >=94=9)

Decay automático por:
- Daily drawdown: ≥1.0%→+1, ≥1.5%→+2, ≥2.5%→+4
- Consecutive losses: 2→+1, 3→+2, 4→+3, 5→+4, 6→+5
- Spread: wide→+1, very_wide→+3
- Session: asian→+1, off→+3
- News risky: <30min→+2, <15min→+3, <5min→+5
- Entropy penalty: abs(entropy.tier_penalty)

Capital Profile Selector:
- <$500 → MICRO (3x lev, 0.5%, BTC only, no tranche)
- $500–$2k → SMALL (5x lev, 1.0%, BTC+ETH)
- $2k–$20k → STANDARD (8x lev, 1.5%, BTC+ETH+SOL, tranche, pyramiding tier6+)
- >$20k → ADVANCED (10x lev, 2.0%, multi-strategy)

Strategy Mode Selector:
- TRENDING_UP_STRONG + tier >= 8 → TREND_FOLLOW_LONG_AGGRESSIVE
- TRENDING_UP_STRONG → TREND_FOLLOW_LONG
- TRENDING_DOWN_STRONG → TREND_FOLLOW_SHORT
- RANGING_LOW_VOL → MEAN_REVERSION (scalps nas extremidades)
- RANGING_HIGH_VOL → MEAN_REVERSION_SCALP
- RISK_OFF → DEFENSIVE
- NEWS_EVENT + opportunity_score > 60 → NEWS_TRADE
- tier <= 1 → OBSERVATION

ARESSIGNAL BUILDER:
Monta e publica o AresSignal completo (ver seção 10 do blueprint para todos os campos).
Publica em Redis Stream hermes:signals TTL 5m.
Escreve em PostgreSQL tabela signals.
Inclui todos os prompt_versions dos workers Oracle.

STACK: Python 3.12, Redis, PostgreSQL async, structlog
```

---

### Prompt 5 — Rust Executor Soberano

```
Crie o ARES EXECUTOR em Rust — componente soberano de execução em Bybit Perpetuals.

REGRA ABSOLUTA: não analisa, não interpreta texto, não improvisa. Recebe AresSignal (JSON), valida 18 regras, executa na Bybit em < 10ms.

SAFETY STATE MACHINE (enum SafetyState):
- Normal: hermes heartbeat < 60s — operação completa
- Tactical: heartbeat > 60s — scalps M5/M15, conf ≥ 0.85, size 0.5x, lev 2x
- Failsafe: heartbeat > 300s — só manter posições existentes
- Panic: Bybit ou Redis offline — cancelar TUDO imediatamente

18 VALIDAÇÕES SEQUENCIAIS (em ordem, bloqueia na primeira falha):
1. Safety state OK?
2. Signal não stale? (M15:<200ms, M30:<2s, H4:<10s)
3. Regime permite trading? (VOLATILE_PANIC bloqueia)
4. Pyth sanity OK? (|Bybit-Pyth| > 0.5% = alerta, > 1.0% = bloqueia)
5. Chainlink sanity OK? (> 1.0% = bloqueia)
6. Session não em pausa?
7. Economic calendar OK? (evento alto impacto < 2h = bloqueia — EXCETO se news_trade_mode=true)
8. Funding timing OK? (< 30min reset + |funding| > 0.04% = bloqueia)
9. Daily drawdown OK? (≥ 5% bloqueia 24h; ≥ 3% size -50%)
10. Weekly drawdown OK? (≥ 10% bloqueia 72h)
11. Capital profile: clamp leverage e size silenciosamente
12. Regime guardrails: aplica max_leverage e max_size do regime
13. Correlation exposure: BTC+ETH corr > 0.87 = tratar como 1 posição
14. RR ratio ≥ 2.0
15. Stop Loss presente (ou aplica default conservador)
16. ML ↔ ORACLE coherence (divergência + tier < 7 = bloqueia)
17. Hardcoded Rules (lidas do Redis hermes:hardcoded_rules)
18. Concurrent risk < 2%

RISK ENGINE:
- Base risk por tier (0→0%, 1→0.1%, 2→0.2%, 3→0.3%, 4→0.35%, 5→0.40%, 6-7→0.45%, 8-9→0.50%)
- Multiplicadores: quality (Excellent=1.0, Good=0.85, Fair=0.65, Poor=0.40), volatility (Low=1.1, Normal=1.0, High=0.8, Extreme=0.5), reversal_risk (>60%→0.6x, >45%→0.8x), drawdown (Kelly: 1-dd/5%), movement_energy (>0.70→1.1x, <0.30→0.6x)
- Hard limit: HARD_LIMIT_RISK_PER_TRADE = 0.5%

SL ENGINE (8 modos por atr_mult):
fixed_tight(1.0x), fixed_normal(1.3x), atr_tight(1.5x), atr_normal(2.0x), atr_dynamic(2.5x), adaptive_wide(3.0x), dynamic_adaptive(3.5x), news_wide(4.0x)
Ajustes: volatility EXTREME → SL*1.4; reversal_risk > 65% → SL*0.80; regime RANGING → SL*0.75; nunca dentro do spread*2.5

TP ENGINE (8 modos):
conservative_fixed(RR=1.5), conservative(1.8), partial_conservative(2.0), partial_balanced(2.5+runner3.5), partial_runner(3.0+runner5.0), runner_expansive(3.5+runner7.0), full_runner(4.0+runner9.0), max_runner(5.0+runner12.0)
Ajustes: signal_quality EXCELLENT + tier ≥ 6 → base_rr*1.20; momentum_score > 80 → base_rr*1.10; exhaustion_prob > 55% → base_rr*0.80

TRAILING ENGINE (4 modos):
- Fixed: distância fixa em ATR
- Adaptive: ATR trailing, aperta se reversal_risk > 55% (distance*0.70)
- Structural: SL abaixo/acima da EMA lenta + buffer ATR (evita stops matemáticos)
- MomentumBased: momentum>75→dist=ATR*3.5, 55-75→2.5, <55→1.5; exhaustion>65→dist*0.65

TRANCHE ENTRY:
- T1 (60%): POST_ONLY → MARKET em 30s se não preencher
- T2 (40%): LIMIT em pullback 0.35%
  - Se preço sobe >0.8% sem pullback → entrar a MARKET
  - Se SL atingido → cancelar T2
  - Timeout 30min → cancelar T2
- NEWS_TRADE: entrada única (urgência)
- Capital profile MICRO/SMALL: entrada única

POSITION MANAGER (a cada nova vela):
Fechar Total: regime VOLATILE_PANIC | daily_drawdown ≥ 3% | direção invertida (ML+ORACLE concordam) | exhaustion>78%+lucro>0.3% | reversal>72%+fake_breakout>65%+lucro>0.2% | time-exit
Fechar Parcial (50%): exhaustion>55%+lucro>0.5%+ainda não fez parcial
Mover SL Breakeven: lucro ≥ 1.0x sl_distance + SL não está no BE ainda
Trailing: ativa após breakeven, recalcula a cada vela

PYRAMIDING (tier 6+, STANDARD/ADVANCED):
Condições: posição em lucro ≥ 0.8xSL | deceleration<45% | reversal<40% | exhaustion<50% | score>=entry_score*0.90 | concurrent<1.80%
Lote: 50% do original; máximo: tier6→2, tier7→3, tier8→4, tier9→5

NEWS TRADE ENGINE:
Ativado se: regime==NEWS_EVENT E opportunity_score>60 E tier>=4 E daily_drawdown<2%
- Entrada rápida sem tranche
- SL modo news_wide (4x ATR)
- TP: T1 em 1.5 RR (60%), runner em 5 RR
- Trailing: Adaptive (aperta rápido)
- Time-exit: máximo 4h

TIME-EXIT por capital profile:
- MICRO: M15→4h, H1→16h, H4→24h
- SMALL: M15→6h, H1→20h, H4→30h
- STANDARD/ADVANCED: M15→8h, H1→24h, H4→36h

SHADOW EXECUTOR (paralelo):
- Cada sinal aprovado → shadow_trade simulado em paralelo
- Grava em Redis Stream hermes:shadow_trades TTL 7d
- Para detecção de slippage e validação de novos parâmetros

/dev/shm/ares_state.json: lido em Modo Tático
Escrita atômica pelo Python (tmp → rename), leitura em nanosegundos pelo Rust

STACK: Rust 1.82+, tokio, serde_json, reqwest, redis-rs, sqlx, tonic (gRPC)
Crates Bybit: implementar signing HMAC-SHA256, REST + WebSocket
Testes unitários: risk_engine, sl_engine, tp_engine, validation pipeline completa
```

---

### Prompt 6 — Auditor Offline + Bootstrap

```
Crie o ARES AUDITOR OFFLINE, REPLAY ENGINE e RAG BOOTSTRAP em Python 3.12.

AUDITOR (batch — NUNCA em tempo real):
- Roda às 3h UTC diariamente
- Carrega trades das últimas 24h do PostgreSQL
- Chama Claude Sonnet com prompt de auditoria (ver blueprint seção 9)
- Gera HermesReport em JSON: session_quality, detected_issues, weight_suggestions, new_hardcoded_rule_candidates, regime_notes, entropy_correlation
- Envia via Telegram se priority = high ou critical
- NUNCA aplica mudanças automaticamente — tudo via aprovação humana

AUTOPSIA PROGRAMÁTICA (< 100ms, sem LLM, chamada a cada loss):
8 flags checadas:
1. vpin_high: VPIN > 0.60 na entrada
2. funding_extreme: |funding| > 0.04% na entrada
3. circuit_breaker: failure_count >= 2 no momento
4. drift_detected: algum modelo tinha drift ativo
5. deribit_diverge: P/C > 2.0 com BUY | P/C < 0.5 com SELL
6. conflict_score_high: conflict_score > 0.30
7. news_not_evaluated: news_impact > 0.6 mas opportunity_worker não rodou
8. polymarket_diverge: P(bear) > 0.65 com BUY (se disponível)
Grava em PostgreSQL (loss_autopsy) + ChromaDB (hermes_loss_autopsy)

PATTERN DETECTOR:
- Roda pelo Auditor
- Agrupa autopsias por pattern_hash (combinação de flags)
- Detecta padrões com ≥ 20 ocorrências E acurácia de predição ≥ 78%
- Propõe hardcoded rule candidate

RULE PROPOSER:
- Formata candidato em formato legível + JSON para hardcoded_rules
- Envia via Telegram para aprovação humana
- Após aprovação: insere em hardcoded_rules PostgreSQL + Redis Hash hermes:hardcoded_rules

REPLAY ENGINE:
- Carrega PandoraSignals de uma data do PostgreSQL
- Reprocessa com parâmetros atuais ou alternativos
- Compara tier_original vs tier_replayed vs resultado real
- Gera ReplayReport para calibração

RAG BOOTSTRAP (scripts/rag_bootstrap.py):
- Argumento: --months 3 --symbols BTCUSDT ETHUSDT
- Lê OHLCV histórico
- Executa ML Engine em modo replay (sem Oracle Box)
- Simula decisões com regras hardcoded
- Calcula resultados hipotéticos
- Popula ChromaDB: wins → trade_memory, losses (com autopsia) → loss_autopsy
- Tempo: 10–30 minutos para 3 meses
- Temporal decay: score_final = cosine_similarity * exp(-days_old / 30)
- Hard filter: excluir trades > 90 dias

CHROMADB COLLECTIONS:
- ares_trade_memory: trades ganhos com token de regime
- ares_loss_autopsy: trades perdidos com flags de autopsia
- Metadata: regime, timeframe, timestamp, flags[]

STACK: Python 3.12, Anthropic SDK, PostgreSQL async, ChromaDB, Redis, structlog, schedule
```

---

*ARES TRADING SYSTEM — Blueprint Definitivo v1.0*  
*Rust Data Engine · Python ML Engine · Oracle Box (8 Workers, 5 LLMs) · Fusion Engine · Tier Engine · Rust Executor · Auditor Offline*  
*PostgreSQL/TimescaleDB · Redis 7 · ChromaDB · Grafana*  
*Exchange: Bybit Perpetuals · BTC · ETH · SOL*  
*"A melhor análise forma a melhor entrada."*
