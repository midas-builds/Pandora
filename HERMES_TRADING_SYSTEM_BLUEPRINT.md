# HERMES TRADING SYSTEM
## Blueprint de Codificação — Antigravity IDE

> **Instruções para o Agente de Codificação (Claude no Antigravity IDE)**
> Cole cada prompt em ordem. Cada bloco é autocontido. Valide antes de prosseguir.

---

## NOTAS CRÍTICAS PARA O AGENTE

> **ARQUITETURA: 4 COMPONENTES APENAS**
> 1. Rust Collector (systemd: hermes-collector.service) — dados + TODOS os oráculos + microestrutura
> 2. ML Engine (Docker) — features + ensemble + TimeSeal
> 3. Hermes Agent (Docker) — decisão + RAG + Sub-Agentes internos
> 4. Rust Executor (systemd: hermes-executor.service) — execução + safety

> **SEM CONTAINERS DE ORÁCULOS PYTHON** — todos os oráculos rodam como tasks tokio no Rust Collector.
> **HERMES = NOUS RESEARCH HERMES AGENT** (https://hermes-agent.nousresearch.com/docs). Rust Bots NÃO têm nome.
> **BYBIT = EXCHANGE DE EXECUÇÃO**. Binance = apenas dados de mercado via WebSocket.
> **PYTH = ORÁCULO PRIMÁRIO** (SDK Rust). Chainlink = backup via alloy-rs.
> **SEM TRADING AGENTS FRAMEWORK**. Sentimento: Rust coleta → ML Engine score → Sub-Agente sintetiza.
> **ORDEM OBRIGATÓRIA**: prompts 1→23. Não pular etapas. Validar antes de prosseguir.

---

## ÍNDICE DE PROMPTS

1. Scaffold do Projeto — 4 Componentes
2. Proto Files — gRPC Definitions
3. TimescaleDB Schema Completo
4. TimeSeal — Dataclass Python Canônico (90+ campos)
5. ML Engine — Adaptação dos 3 Arquivos Base
6. ML Engine — Volume Profile + Sentiment Scorer + Deribit + Macro Features
7. ML Engine — FastAPI + Backpressure LIFO + Regime Guardrails
8. Hermes Orchestrator — Sub-Agentes + Dual RAG + Heartbeat
9. Hermes — Loss Autopsy + Hardcoded Rules + Shared Memory Writer
10. Rust Collector — Cargo.toml + Config + Main
11. Rust Collector — WebSockets Binance + Bybit
12. Rust Collector — Oráculos Pyth + Chainlink + Deribit + Coinglass
13. Rust Collector — Oráculos Macro + News + Economic Calendar
14. Rust Collector — Microestrutura VPIN + Aggressor + Book Delta + Session State
15. Rust Collector — gRPC Server + DB Writer + Alertas
16. Rust Executor — Cargo.toml + Safety State Machine + Heartbeat Monitor
17. Rust Executor — 15 Validações + Dynamic Guardrails + Oracle Check
18. Rust Executor — Order Manager + Partial Entry + Trailing Stop
19. Rust Executor — Modo Tático + Shadow Trading + Hardcoded Rules
20. systemd Services + Deploy Scripts + RAG Bootstrap
21. Docker Compose — Stack Final (7 containers)
22. Grafana Dashboards — 4 Painéis
23. Hermes MCP — PostgreSQL Server + Hermes como MCP Server
24. Checklist de Validação Final

---

## 1. SCAFFOLD DO PROJETO — 4 COMPONENTES

```
Crie a estrutura completa de diretórios do HERMES TRADING SYSTEM.
São exatamente 4 componentes. NÃO criar containers de oráculos separados.

hermes-trading/
├── proto/
│   ├── collector_data.proto    (Rust Collector → ML Engine)
│   └── executor_control.proto  (Hermes → Rust Executor)
│
├── rust_collector/                        (systemd: hermes-collector.service)
│   ├── src/
│   │   ├── main.rs
│   │   ├── config.rs
│   │   ├── websocket/
│   │   │   ├── binance.rs      (OHLCV 1M-1D + aggTrades + depth20@100ms)
│   │   │   └── bybit.rs        (Funding + OI + Liquidações)
│   │   ├── oracles/
│   │   │   ├── pyth.rs         (SDK pyth-sdk, loop 3s)
│   │   │   ├── chainlink.rs    (alloy-rs, loop 30s)
│   │   │   ├── deribit.rs      (P/C ratio + IV + max pain, 5min)
│   │   │   ├── coinglass.rs    (funding multi-exchange + L/S, 5min)
│   │   │   ├── fear_greed.rs   (alternative.me, 1h)
│   │   │   ├── macro_data.rs   (Yahoo Finance HTTP + Glassnode + CryptoQuant, 1h)
│   │   │   ├── etf_flows.rs    (Alpha Vantage IBIT+FBTC, 4h)
│   │   │   ├── whale_alert.rs  (transações >$1M, 15min)
│   │   │   └── news.rs         (CryptoPanic + CoinDesk RSS + Reddit, 15min)
│   │   ├── microstructure/
│   │   │   ├── vpin.rs         (bucket_size por ativo, ver config.toml)
│   │   │   ├── aggressor.rs    (janela 30s)
│   │   │   ├── book_delta.rs   (velocity)
│   │   │   └── absorption.rs
│   │   ├── metrics/
│   │   │   ├── conflict_score.rs   (|ML_signal - Flow_signal|)
│   │   │   ├── conviction_index.rs (Vol_buy × Poly_bull)
│   │   │   ├── session_state.rs    (sessão atual + próxima pausa + funding countdown)
│   │   │   └── movement_energy.rs  (ATR_rank × volume_ratio)
│   │   ├── economic_calendar.rs    (eventos macro próximas 48h)
│   │   ├── alerts/
│   │   │   └── degradation.rs      (ORACLE_OFFLINE, SPREAD_ANOMALY, etc.)
│   │   ├── grpc_server.rs          (serve dados ao ML Engine)
│   │   └── db_writer.rs            (batch writer TimescaleDB, flush 1s)
│   ├── proto/
│   ├── build.rs
│   └── Cargo.toml
│
├── rust_executor/                         (systemd: hermes-executor.service)
│   ├── src/
│   │   ├── main.rs
│   │   ├── config.rs
│   │   ├── state_machine/
│   │   │   ├── safety_states.rs    (NORMAL, TACTICAL, FAILSAFE, PANIC)
│   │   │   └── heartbeat_monitor.rs
│   │   ├── validation/
│   │   │   ├── pipeline.rs         (15 validações sequenciais)
│   │   │   ├── oracle_check.rs     (Pyth + Chainlink sanity)
│   │   │   ├── regime_guardrails.rs
│   │   │   ├── hardcoded_rules.rs
│   │   │   ├── session_check.rs    (session state + economic calendar)
│   │   │   ├── funding_check.rs    (30min antes do reset)
│   │   │   └── exposure_check.rs   (correlation-adjusted)
│   │   ├── order/
│   │   │   ├── manager.rs
│   │   │   ├── partial_entry.rs    (2 tranches 60%+40%)
│   │   │   ├── trailing_stop.rs    (trailing + breakeven autônomos)
│   │   │   └── time_exit.rs
│   │   ├── signal/
│   │   │   └── receiver.rs         (XREADGROUP hermes:signals)
│   │   ├── tactical/
│   │   │   └── scalper.rs          (modo tático Hermes offline)
│   │   ├── shadow/
│   │   │   └── paper_trading.rs    (shadow paper trading paralelo)
│   │   ├── shared_memory/
│   │   │   └── state_reader.rs     (lê /dev/shm/hermes/hermes_state.json)
│   │   └── grpc_client.rs          (recebe comandos do Hermes)
│   ├── proto/
│   ├── build.rs
│   └── Cargo.toml
│
├── ml_engine/
│   ├── cex_intelligence/       (base: gen_12_cex_intelligence.py)
│   │   ├── models/
│   │   │   └── timeseal.py     (dataclass TimeSeal, 11 blocos, 90+ campos)
│   │   └── config.py
│   ├── nexus/                  (base: gen_02_nexus_signal_v2.py)
│   │   ├── feature_builder.py  (100+ features, Polars + DuckDB)
│   │   ├── regime_classifier.py
│   │   ├── ensemble.py         (LightGBM + XGBoost + RF + calibração)
│   │   ├── correlation_tracker.py   (ativar do gen_02_v2)
│   │   ├── correlation_modifier.py  (5 regras BTC-ETH-SOL)
│   │   ├── volume_profile.py   (POC + VA + poc_entry_quality)
│   │   ├── sentiment_scorer.py (VADER + keywords + Haiku condicional)
│   │   ├── deribit_features.py
│   │   ├── macro_features.py   (correlações DXY/SPY/VIX rolling 4h)
│   │   ├── circuit_breaker.py
│   │   ├── drift_detector.py
│   │   ├── confidence_decay.py
│   │   └── liquidity_scorer.py
│   ├── training/
│   │   └── trainer.py          (retreino + drift check + versioning)
│   ├── grpc_client.py          (recebe dados do Rust Collector)
│   ├── api/
│   │   └── server.py           (FastAPI + LIFO backpressure)
│   ├── requirements.txt
│   └── Dockerfile
│
├── hermes_orchestrator/
│   ├── src/
│   │   ├── orchestrator.py         (Nous Research Hermes Agent)
│   │   ├── sub_agents.py           (3 Sub-Agentes paralelos asyncio.gather)
│   │   ├── rag_manager.py          (dual RAG com temporal decay)
│   │   ├── loss_autopsy.py         (7 flags programáticas <100ms)
│   │   ├── hardcoded_rules_engine.py
│   │   ├── shared_memory_writer.py (escrita atômica /dev/shm)
│   │   └── timeframe_scheduler.py
│   ├── prompts/
│   │   ├── system_m15.txt
│   │   ├── system_m30plus.txt
│   │   ├── system_autopsy.txt
│   │   ├── system_subagent_technical.txt   (sem ml_briefing)
│   │   ├── system_subagent_sentiment.txt
│   │   └── system_subagent_macro.txt
│   ├── requirements.txt
│   └── Dockerfile
│
├── scripts/
│   ├── init_db.sql
│   ├── rag_bootstrap.py        (pré-popula ChromaDB ~15-30 dias simulados)
│   ├── install_systemd.sh      (hermes-collector + hermes-executor)
│   ├── deploy.sh
│   └── health_check.sh
│
├── grafana/
│   ├── dashboards/
│   │   ├── hermes_main.json
│   │   ├── hermes_autopsy.json
│   │   ├── hermes_session.json
│   │   └── hermes_correlations.json
│   └── datasources/timescaledb.yml
│
├── docker-compose.yml          (7 containers — Rust são systemd, não Docker)
├── .env.example
└── README.md

Criar todos os arquivos com placeholder mínimo válido.
Criar .env.example com todas as variáveis do Manual.
Listar todos os arquivos criados e confirmar a estrutura.
```

---

## 2. PROTO FILES — GRPC DEFINITIONS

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

message Tick { string symbol = 1; double price = 2; double qty_usd = 3; bool is_buyer_maker = 4; int64 timestamp_ms = 5; }
message TickRequest { string symbol = 1; }

service CollectorData {
  rpc GetLatestOHLCV(OHLCVRequest) returns (OHLCVResponse);
  rpc GetMicrostructure(MicroRequest) returns (MicroResponse);
  rpc GetOracleSnapshot(OracleRequest) returns (OracleSnapshot);
  rpc StreamTicks(TickRequest) returns (stream Tick);
}

FILE: proto/executor_control.proto
syntax = "proto3";
package executor;

message EmergencyRequest { string reason = 1; }
message EmergencyResponse { bool success = 1; string message = 2; }
message PauseRequest { int32 duration_seconds = 1; string reason = 2; }
message PauseResponse { bool success = 1; }
message RegimeHint { string regime = 1; int32 max_leverage = 2; double max_size_pct = 3; string macro_trend = 4; int64 timestamp_ms = 5; }
message Ack { bool ok = 1; }

service ExecutorControl {
  rpc EmergencyCloseAll(EmergencyRequest) returns (EmergencyResponse);
  rpc PauseTrading(PauseRequest) returns (PauseResponse);
  rpc UpdateRegimeHint(RegimeHint) returns (Ack);
}

Criar rust_collector/build.rs e rust_executor/build.rs:
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(
            &["../proto/collector_data.proto", "../proto/executor_control.proto"],
            &["../proto"],
        )?;
    Ok(())
}

Criar ml_engine/proto_gen.sh para gerar Python stubs via grpc_tools.protoc.

Validar: cd rust_collector && cargo build 2>&1 | grep -E "^error" | head -5
Esperado: zero linhas de error
```

---

## 3. TIMESCALEDB SCHEMA COMPLETO

```
Crie scripts/init_db.sql completo.

EXTENSÕES:
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

TABELAS E HYPERTABLES OBRIGATÓRIOS:

1. ohlcv (hypertable, chunk_time_interval 7 days)
2. trades (hypertable) — incluir estas colunas novas:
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
   hermes_reasoning TEXT,
   veto_checks_passed TEXT[] DEFAULT '{}',
   model_version VARCHAR(50)

3. shadow_trades (hypertable) — mesmas colunas + signal_id para JOIN

4. signals — incluir: session_at_signal, poc_entry_quality,
   movement_energy, rejection_layer, rejection_reason, hardcoded_rule_blocked

5. news_raw (hypertable, chunk 1 day):
   time TIMESTAMPTZ, source VARCHAR(20), headline TEXT,
   url TEXT, impact_score DOUBLE PRECISION, symbol_mentioned VARCHAR(20)

6. news_scores (hypertable):
   time TIMESTAMPTZ, symbol VARCHAR(20), news_impact_score DOUBLE PRECISION,
   news_sentiment VARCHAR(20), news_catalyst_near BOOLEAN,
   top_headlines TEXT[], haiku_summary TEXT

7. volume_profile_history (hypertable):
   time TIMESTAMPTZ, symbol VARCHAR(20), poc_price DOUBLE PRECISION,
   poc_strength DOUBLE PRECISION, value_area_high DOUBLE PRECISION,
   value_area_low DOUBLE PRECISION

8. microstructure_history (hypertable)
9. loss_autopsy — incluir: conflict_score, poc_entry_quality, movement_energy_at_entry
10. hardcoded_rules:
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

11. economic_events:
    event_id UUID PRIMARY KEY, event_name VARCHAR(100),
    datetime_utc TIMESTAMPTZ, impact VARCHAR(10)

12. correlation_history (hypertable)
13. deribit_history (hypertable)
14. ml_features_history (hypertable, retention 7 days)

VIEWS OBRIGATÓRIAS:
1. session_performance_analysis — win_rate e PnL por sessão e símbolo
2. shadow_vs_live — slippage semanal live vs shadow
3. loss_autopsy_patterns — flags mais comuns por regime
4. hardcoded_rules_effectiveness — efetividade das regras
5. performance_by_regime — métricas por regime
6. daily_performance — PnL diário

ÍNDICES em: (symbol, time DESC), (symbol, status), (session_at_entry),
            (ml_regime), (poc_entry_quality), (signal_id), (conflict_score_at_entry)

Validar:
docker exec hermes-db psql -U hermes hermesdb -c "\dt" | wc -l
Esperado: >14 tabelas

docker exec hermes-db psql -U hermes hermesdb -c "\d trades" | grep -E "session|poc|vpin|tranche|hardcoded"
Esperado: 10+ novas colunas
```

---

## 4. TIMESEAL — DATACLASS PYTHON CANÔNICO

```
Crie ml_engine/cex_intelligence/models/timeseal.py

@dataclass com 11 blocos e 90+ campos. Todos os campos têm defaults.
Usar field(default_factory=list) e field(default_factory=dict) para coleções.

BLOCOS EXATOS (na ordem):

# Metadados
signal_id: str = ""
symbol: str = ""
timeframe: str = ""
generated_at_ms: int = 0
sequence_id: int = 0

# BLOCO 1: oracle_snapshot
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
funding_timing_risk: str = "low"     # "low"|"medium"|"high"
session_state: str = "unknown"       # "asian"|"london"|"newyork"|"overlap"|"low_liq"
pause_window_active: bool = False
economic_event_near: dict = field(default_factory=dict)
polymarket_bull_prob: float = 0.5
polymarket_bear_prob: float = 0.5
polymarket_sentiment_shift_1h: float = 0.0
polymarket_diverges_price: bool = False

# BLOCO 2: ml_output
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
ml_briefing: str = ""    # NÃO enviado ao Sub-Agente Técnico

# BLOCO 3: volume_profile
poc_price: float = 0.0
poc_strength: float = 0.0
value_area_high: float = 0.0
value_area_low: float = 0.0
inside_value_area: bool = False
distance_from_poc_pct: float = 0.0
poc_relative_to_price: str = "unknown"
breakout_from_va: bool = False
poc_entry_quality: str = "unknown"

# BLOCO 4: microstructure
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

# BLOCO 5: cex_specific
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

# BLOCO 6: correlation_context
btc_eth_corr_4h: float = 0.0
btc_eth_corr_1h: float = 0.0
eth_btc_ratio_slope: float = 0.0
sol_btc_beta_24h: float = 1.0
btc_dominance_pct: float = 50.0
btc_dominance_delta_1h: float = 0.0
correlation_confidence_modifier: float = 0.0
correlation_risk_level: str = "normal"

# BLOCO 7: macro_context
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

# BLOCO 8: deribit_context
deribit_put_call_ratio: float = 1.0
deribit_max_pain_usd: float = 0.0
deribit_iv_30d: float = 0.0
deribit_total_put_oi: float = 0.0
deribit_total_call_oi: float = 0.0
deribit_signal: str = "neutral"
deribit_veto_active: bool = False

# BLOCO 9: agents_analysis
analysis_type: str = "full"
consensus_count: int = 0
technical_bias: str = "neutral"
sentiment_bias: str = "neutral"
news_impact: str = "low"
fundamental_bias: str = "neutral"
risk_assessment: str = "moderate"
formatted_summary: str = ""

# BLOCO 10: rag_context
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

# BLOCO 11: hermes_decision + execution_hints + risk_overlay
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

MÉTODOS OBRIGATÓRIOS:
- to_redis_dict() -> dict
- from_redis_dict(cls, data: dict) -> "TimeSeal"
- to_executor_subset() -> dict  (apenas oracle_snapshot + hermes_decision + execution_hints + risk_overlay)
- to_technical_agent_context() -> dict  (sem ml_briefing — independência do Sub-Agente)
- to_sentiment_agent_context() -> dict
- to_macro_agent_context() -> dict
- to_hermes_full_prompt() -> str  (converte tudo em texto legível para o LLM principal)

Validar:
python3 -c "
from ml_engine.cex_intelligence.models.timeseal import TimeSeal
t = TimeSeal()
fields = list(t.__dataclass_fields__.keys())
required = ['movement_energy', 'poc_price', 'poc_entry_quality', 'news_impact_score',
            'next_funding_reset_min', 'session_state', 'tranche_split',
            'hardcoded_rules_applied', 'correlation_adjusted_exposure_pct',
            'chainlink_dev_gradient_10m', 'economic_event_near', 'whale_activity']
missing = [f for f in required if f not in fields]
print(f'TimeSeal: {len(fields)} campos. Missing: {missing}')
"
Esperado: 90+ campos, missing=[]
```

---

## 5. ML ENGINE — ADAPTAÇÃO DOS 3 ARQUIVOS BASE

```
ARQUIVOS BASE em /mnt/user-data/uploads/:
  gen_12_cex_intelligence.py  — base principal
  gen_02_nexus_signal.py      — CircuitBreaker, DriftDetector base
  gen_02_nexus_signal_v2.py   — CorrelationTracker, LiquidityScorer, PatternLearner (preferir)

REGRA: Reutilizar e adaptar. NÃO reescrever do zero.

1. ml_engine/nexus/regime_classifier.py
   8 regimes. Publicar hermes:regime_guardrails (Redis Hash, TTL 15min):
   {regime, regime_confidence, max_leverage, max_position_size_pct, max_total_exposure_pct, allow_trading, updated_at_ms}

   LIMITES POR REGIME:
   trending_up_strong:    max_leverage=8,  max_size=2.0%, max_exp=12%, allow=true
   trending_down_strong:  max_leverage=8,  max_size=2.0%, max_exp=12%, allow=true
   ranging_low_vol:       max_leverage=3,  max_size=1.0%, max_exp=6%,  allow=true
   ranging_high_vol:      max_leverage=2,  max_size=0.8%, max_exp=5%,  allow=true
   risk_on:               max_leverage=6,  max_size=1.5%, max_exp=10%, allow=true
   risk_off:              max_leverage=2,  max_size=1.0%, max_exp=5%,  allow=true
   volatile:              max_leverage=0,  max_size=0%,   max_exp=0%,  allow=false
   systemic_risk:         max_leverage=0,  max_size=0%,   max_exp=0%,  allow=false

2. ml_engine/nexus/correlation_tracker.py
   ATIVAR do gen_02_nexus_v2.
   Calcular: btc_eth_corr_4h, btc_eth_corr_1h, eth_btc_ratio_slope, sol_btc_beta_24h

3. ml_engine/nexus/correlation_modifier.py (NOVO — criar do zero)
   5 regras de modificação de confiança:
   R1: BTC BUY + ETH/BTC subindo + corr_4h>0.80 → modifier +0.08
   R2: BTC BUY + ETH caindo + corr_1h>0.70 → modifier -0.15
   R3: SOL BUY + BTC em alta confirmada + beta>1.2 → modifier +0.10
   R4: ETH/SOL BUY + BTC dominance +0.5% em 1h → modifier -0.12
   R5: corr>0.95 todos os pares (crise) → modifier -0.25
   Retornar: (modifier: float, reason: str)

4. ml_engine/nexus/feature_builder.py
   Usar Polars para DataFrames. Usar DuckDB para queries históricas.
   Adicionar feature: movement_energy = atr_percentual_rank_20 * volume_ratio_vs_media_20
   Timeout rígido 150ms via asyncio.wait_for().
   Se timeout: retornar {"direction":"neutral","confidence":0.0,"reason":"inference_timeout"}

5. ml_engine/nexus/ensemble.py
   LightGBM + XGBoost + RF com Platt Scaling + Isotonic Regression.
   Signal weights conforme o Manual.
   Publicar campo ml_briefing no TimeSeal (apenas para Hermes, NÃO para Sub-Agente Técnico).

6. ml_engine/grpc_client.py
   Client gRPC para receber dados de alta frequência do Rust Collector.
   Fallback automático para Redis se gRPC indisponível.

Validar:
python3 -c "from ml_engine.nexus.correlation_modifier import CorrelationConfidenceModifier; print('OK')"
python3 -c "from ml_engine.nexus.regime_classifier import RegimeClassifier; print('OK')"
```

---

## 6. ML ENGINE — VOLUME PROFILE + SENTIMENT SCORER + DERIBIT + MACRO

```
1. ml_engine/nexus/volume_profile.py

class VolumeProfileCalculator:
    def calculate(self, symbol: str, db_conn) -> VolumeProfileResult:
        # Query DuckDB: velas M5 dos últimos 2 dias
        # Criar buckets de preço com largura de 0.1%
        # Para cada bucket: somar volume negociado
        # POC = bucket com maior volume total
        # Value Area = conjunto de buckets que somam 70% do volume total
        #
        # Campos retornados: poc_price, poc_strength, value_area_high, value_area_low,
        #   poc_relative_to_price, inside_value_area, breakout_from_va, poc_entry_quality
        #
        # poc_entry_quality logic:
        #   breakout_from_va=True E POC abaixo do preço (BUY) -> "near_poc_breakout"
        #   POC abaixo do preço em BUY -> "poc_support"
        #   inside_value_area=True -> "inside_va_no_edge"
        #   POC acima do preço em BUY -> "poc_resistance"
        #   Pullback ao topo da VA com POC abaixo -> "above_va_pullback"

2. ml_engine/nexus/sentiment_scorer.py

BULLISH_KEYWORDS = ["ETF","institutional","BlackRock","accumulation",
                    "halving","adoption","approval","inflow","upgrade"]
BEARISH_KEYWORDS = ["hack","exploit","SEC","ban","crash","FUD",
                    "liquidation","scam","breach","seized"]

class NewsSentimentScorer:
    async def score_cycle(self, redis_client) -> NewsScores:
        headlines = await redis_client.xrevrange("hermes:news_raw", count=50)
        # Passo 1: VADER score para todos (offline, <5ms total)
        vader_scores = {h["id"]: self.vader.polarity_scores(h["headline"]) for h in headlines}
        # Passo 2: keyword impact scoring
        impact_scores = {h["id"]: self._keyword_impact(h["headline"]) for h in headlines}
        # Passo 3: top-3 com impact > 0.7 recebem Haiku analise (paralela, ~300ms)
        top3 = sorted(headlines, key=lambda h: impact_scores.get(h["id"],0), reverse=True)[:3]
        haiku_summary = ""
        if any(impact_scores.get(h["id"],0) > 0.7 for h in top3):
            haiku_summary = await self._haiku_analysis_async(top3)
        return NewsScores(
            news_impact_score=max(impact_scores.values(), default=0.0),
            news_sentiment=self._classify(vader_scores, impact_scores),
            news_catalyst_near=any(s > 0.85 for s in impact_scores.values()),
            top_headlines=[h["headline"] for h in top3],
            haiku_summary=haiku_summary
        )

3. ml_engine/nexus/deribit_features.py

class DeribitFeatureIntegrator:
    PC_VETO    = 2.5   # veto BUY se P/C > 2.5 com preco subindo
    PC_WARNING = 2.0   # reduzir confianca BUY em 15%
    PC_GREED   = 0.70  # exuberancia, cautela LONG
    PC_CAPITUL = 1.5   # possivel capitulacao com preco caindo, boost contrarian BUY

    def extract_features(self, deribit_data: dict, price_trend: str) -> DeribitFeatures:
        pc = deribit_data.get("btc_put_call_ratio", 1.0)
        if pc > self.PC_VETO and price_trend == "up":
            signal = "hedge_detected"
        elif pc > self.PC_WARNING:
            signal = "bearish_hedge"
        elif pc < self.PC_GREED:
            signal = "exuberance"
        elif pc > self.PC_CAPITUL and price_trend == "down":
            signal = "capitulation"
        else:
            signal = "neutral"
        return DeribitFeatures(signal=signal, veto_active=(pc > self.PC_VETO and price_trend == "up"))

4. ml_engine/nexus/macro_features.py

class MacroFeatureBuilder:
    def build_rolling_correlations(self, btc_closes, dxy_closes, spy_closes) -> dict:
        # Usar Polars pl.Series.pearson_corr() para velocidade
        # janela 96 periodos de 15min = 4h rolling
        # Retornar: btc_dxy_corr_4h, btc_spy_corr_4h

Validar:
python3 -c "from ml_engine.nexus.volume_profile import VolumeProfileCalculator; print('VP OK')"
python3 -c "from ml_engine.nexus.sentiment_scorer import NewsSentimentScorer; print('Sentiment OK')"
python3 -c "from ml_engine.nexus.deribit_features import DeribitFeatureIntegrator; print('Deribit OK')"
```

---

## 7. ML ENGINE — FASTAPI + BACKPRESSURE LIFO + REGIME GUARDRAILS

```
Crie ml_engine/api/server.py

BACKPRESSURE LIFO (critico):
import asyncio

signal_queue: asyncio.Queue = asyncio.Queue(maxsize=1)

async def on_new_candle(symbol: str, timeframe: str):
    if not signal_queue.empty():
        try:
            signal_queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
    await signal_queue.put({"symbol": symbol, "timeframe": timeframe, "ts_ns": time.time_ns()})

async def inference_worker():
    while True:
        signal = await signal_queue.get()
        age_ms = (time.time_ns() - signal["ts_ns"]) / 1_000_000
        if age_ms > 500:
            logger.warning(f"Sinal descartado por staleness: {age_ms:.0f}ms")
            continue
        await run_full_analysis(signal["symbol"], signal["timeframe"])

ENDPOINTS FastAPI:
GET  /health               -> {"status":"ok","model_loaded":bool,"last_regime":str,"last_inference_ms":int}
GET  /regime               -> regime atual + guardrails do Redis
POST /retrain              -> forccar retreino manual
GET  /timeseal/{sym}/{tf}  -> ultimo TimeSeal gerado
GET  /volume_profile/{sym} -> POC e VA atuais

LOOP PRINCIPAL:
- Ciclo completo a cada 15min
- Responder a sinais via LIFO queue
- Publicar hermes:regime_guardrails a cada ciclo (TTL 15min)
- Publicar hermes:news_scores a cada ciclo (TTL 15min)
- Publicar hermes:volume_profile a cada ciclo (TTL 5min)

Validar: curl http://localhost:8000/health
Esperado: {"status": "ok", "model_loaded": true, ...}
```

---

## 8. HERMES ORCHESTRATOR — SUB-AGENTES + DUAL RAG + HEARTBEAT

```
Crie hermes_orchestrator/src/orchestrator.py

async def run_analysis_cycle(self, symbol: str, timeframe: str):
    ts_raw = await redis.hgetall(f"hermes:ml_signals:{symbol}")
    timeseal = TimeSeal.from_redis_dict(ts_raw)

    veto = await self.pre_llm_veto_check(timeseal)
    if veto.blocked:
        await self._save_rejected_signal(symbol, timeframe, veto)
        await self._publish_heartbeat()
        return

    if self._should_run_full_analysis(timeframe):
        results = await asyncio.gather(
            self.sub_agents.technical_analysis(timeseal.to_technical_agent_context()),
            self.sub_agents.sentiment_analysis(timeseal.to_sentiment_agent_context()),
            self.sub_agents.macro_analysis(timeseal.to_macro_agent_context()),
            return_exceptions=True
        )
        agents_result = self.sub_agents.merge_results(results)
    else:
        tech = await self.sub_agents.technical_analysis(timeseal.to_technical_agent_context())
        agents_result = self.sub_agents.technical_only(tech)
    timeseal = timeseal.with_agents_analysis(agents_result)

    rag_memory, rag_autopsy = await asyncio.gather(
        self.rag_manager.query_similar_trades(symbol, timeframe, timeseal.regime),
        self.rag_manager.query_loss_patterns(symbol, timeseal.regime,
                                              timeseal.order_flow_toxicity_vpin,
                                              timeseal.drift_score)
    )

    hr = await self.hardcoded_rules_engine.check(timeseal)
    if hr.blocked:
        await self._save_rejected_signal(symbol, timeframe, hr)
        await self._publish_heartbeat()
        return
    timeseal = timeseal.with_rag_context(rag_memory, rag_autopsy, hr)

    model = self._select_model(timeframe)
    decision = await self.hermes_llm.decide(timeseal, model=model)
    timeseal = timeseal.with_hermes_decision(decision)

    if decision.side != "NEUTRAL" and decision.confidence >= MIN_CONFIDENCE:
        await redis.xadd("hermes:signals", timeseal.to_redis_dict(), maxlen=100)

    await db.save_signal(timeseal, executed=(decision.side != "NEUTRAL"))
    await self._publish_heartbeat()
    await self.shared_memory_writer.write_state(timeseal)

Crie hermes_orchestrator/src/sub_agents.py

class SubAgents:
    # Sub-Agente Tecnico NAO recebe ml_briefing — independencia garantida

    async def technical_analysis(self, context: dict) -> TechnicalResult:
        # context = timeseal.to_technical_agent_context() — sem ml_briefing
        # Prompt: system_subagent_technical.txt
        # Modelo: claude-haiku-4-5, timeout 3s
        pass

    async def sentiment_analysis(self, context: dict) -> SentimentResult:
        # context inclui news_scores + deribit + polymarket + whale
        # Prompt: system_subagent_sentiment.txt
        pass

    async def macro_analysis(self, context: dict) -> MacroResult:
        # context inclui VIX, DXY, SPY, NUPL, ETF flows, session, calendar
        # Prompt: system_subagent_macro.txt
        pass

    def merge_results(self, results: list) -> AgentsAnalysis:
        # Tratar excecoes de Sub-Agentes com timeout: usar resultado neutro
        # consensus_count = quantos Sub-Agentes concordam com a direcao
        pass

Crie hermes_orchestrator/src/rag_manager.py

class HermesRAGManager:
    async def query_similar_trades(self, symbol, timeframe, regime, max_age_days=90):
        import math
        where = {"$and": [{"symbol": {"$eq": symbol}}, {"regime": {"$eq": regime}}]}
        results = self.trade_memory.query(
            query_texts=[f"[{regime.upper()}] {symbol} {timeframe}"],
            n_results=10, where=where
        )
        scored = []
        for i, doc in enumerate(results["documents"][0]):
            meta = results["metadatas"][0][i]
            sim = 1 - results["distances"][0][i]
            days_old = (datetime.now() - datetime.fromisoformat(meta["timestamp"])).days
            if days_old > max_age_days:
                continue
            temporal_weight = math.exp(-days_old / 30)
            scored.append((sim * temporal_weight, doc, meta))
        top5 = sorted(scored, key=lambda x: -x[0])[:5]
        return self._build_rag_context(top5)

    async def save_trade(self, document: str, result):
        # Prefixar com regime para busca contextual:
        # "[TRENDING_UP] Trade BUY BTCUSDT M30 WIN pnl=1.34%"
        self.trade_memory.add(
            documents=[document],
            metadatas=[{"symbol": result.symbol, "regime": result.regime,
                        "side": result.side, "pnl_pct": result.pnl_pct,
                        "close_reason": result.close_reason,
                        "timestamp": datetime.now().isoformat()}],
            ids=[str(result.trade_id)]
        )

Validar:
python3 -c "from hermes_orchestrator.src.orchestrator import HermesOrchestrator; print('OK')"
python3 -c "from hermes_orchestrator.src.sub_agents import SubAgents; print('OK')"
python3 -c "from hermes_orchestrator.src.rag_manager import HermesRAGManager; print('OK')"
```

---

## 9. HERMES — LOSS AUTOPSY + HARDCODED RULES + SHARED MEMORY

```
Crie hermes_orchestrator/src/loss_autopsy.py

class LossAutopsyEngine:
    # 7 verificacoes programaticas. SEM LLM. Execucao <100ms.

    async def perform_autopsy(self, signal: TimeSeal, result) -> LossAutopsy:
        flags = []

        # P1: Polymarket divergia?
        if ((signal.side == "BUY" and signal.polymarket_bear_prob > 0.60) or
            (signal.side == "SELL" and signal.polymarket_bull_prob > 0.60)):
            flags.append("polymarket_diverged")

        # P2: CircuitBreaker proximo?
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

        return LossAutopsy(
            trade_id=result.trade_id, symbol=signal.symbol, timeframe=signal.timeframe,
            ml_regime=signal.regime, warning_flags=flags,
            vpin_at_entry=signal.order_flow_toxicity_vpin,
            drift_score_at_entry=signal.drift_score,
            deribit_pc_ratio=signal.deribit_put_call_ratio,
            btc_eth_corr_at_entry=signal.btc_eth_corr_4h,
            conflict_score=signal.conflict_score,
            movement_energy_at_entry=signal.movement_energy,
            poc_entry_quality=signal.poc_entry_quality
        )

Crie hermes_orchestrator/src/hardcoded_rules_engine.py

class HardcodedRulesEngine:
    async def check(self, timeseal: TimeSeal) -> HardcodedRuleResult:
        rules = await self._load_active_rules()
        for rule in rules:
            if self._matches(timeseal, rule):
                return HardcodedRuleResult(blocked=True, rule_name=rule.rule_name)
        return HardcodedRuleResult(blocked=False)

    async def analyze_pattern(self, autopsy):
        # Verificar se padrao atinge threshold: acuracia >= 78% E amostra >= 20
        patterns = await db.get_autopsy_patterns(
            symbol=autopsy.symbol, regime=autopsy.ml_regime, min_occurrences=20
        )
        for pattern in patterns:
            if pattern.accuracy >= 0.78 and not await self._rule_exists(pattern):
                await self._propose_rule_via_telegram(pattern)

    async def approve_rule(self, rule_name: str, condition: dict):
        # Chamado quando operador aprova via Telegram
        await db.create_hardcoded_rule(rule_name, condition)
        await redis.hset("hermes:hardcoded_rules", rule_name, json.dumps(condition))

Crie hermes_orchestrator/src/shared_memory_writer.py

import json, os, time
from pathlib import Path

class SharedMemoryWriter:
    PATH = Path("/dev/shm/hermes/hermes_state.json")

    def write_state(self, timeseal, version: int):
        # Escrita atomica: escrever em tmp -> rename. Nunca corrompe o arquivo.
        state = {
            "macro_trend": self._derive_macro_trend(timeseal),
            "regime": timeseal.regime,
            "max_leverage": timeseal.regime_adjusted_max_leverage,
            "session": timeseal.session_state,
            "pause_windows_active": timeseal.pause_window_active,
            "failsafe_enabled": False,
            "written_at_ms": int(time.time() * 1000),
            "version": version
        }
        tmp = self.PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(state))
        os.replace(tmp, self.PATH)  # rename atomico no Linux

Validar:
python3 -c "from hermes_orchestrator.src.loss_autopsy import LossAutopsyEngine; print('Autopsy OK')"
python3 -c "from hermes_orchestrator.src.hardcoded_rules_engine import HardcodedRulesEngine; print('Rules OK')"
python3 -c "from hermes_orchestrator.src.shared_memory_writer import SharedMemoryWriter; print('ShMem OK')"
```

---

## 10. RUST COLLECTOR — CARGO.TOML + CONFIG + MAIN

```
Crie rust_collector/Cargo.toml:

[package]
name = "hermes-collector"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio              = { version = "1", features = ["full"] }
serde              = { version = "1", features = ["derive"] }
serde_json         = "1"
tokio-tungstenite  = { version = "0.23", features = ["native-tls"] }
futures-util       = "0.3"
redis              = { version = "0.25", features = ["tokio-comp", "streams"] }
reqwest            = { version = "0.12", features = ["json"] }
tonic              = "0.11"
prost              = "0.12"
tracing            = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
anyhow             = "1"
chrono             = { version = "0.4", features = ["serde"] }
uuid               = { version = "1", features = ["v4"] }
tokio-postgres     = "0.7"
deadpool-postgres   = "0.12"
quick-xml          = "0.36"
pyth-sdk           = "0.8"
alloy              = { version = "0.3", features = ["providers", "contract", "rpc-types"] }

[build-dependencies]
tonic-build = "0.11"

Crie rust_collector/config.toml:

[general]
redis_url  = "redis://127.0.0.1:6379"
db_url     = "postgresql://hermes:password@localhost:5432/hermesdb"
symbols    = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
grpc_port  = 50051

[websocket]
binance_ws         = "wss://fstream.binance.com/stream"
bybit_ws           = "wss://stream.bybit.com/v5/public/linear"
reconnect_delay_ms = 5000

[pyth_feeds]
BTC = "0xe62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43"
ETH = "0xff61491a931112ddf1bd8147cd1b641375f79f5825126d665480874634fd0ace"
SOL = "0xef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d"

[chainlink_feeds]
BTC_USD = "0xF4030086522a5bEEa4988F8cA5B36dbC97BeE88b"
ETH_USD = "0x5f4eC3Df9cbd43714FE2740f5E3616155c5b8419"

[vpin.BTCUSDT]
bucket_size_usd = 100000
window_buckets  = 50

[vpin.ETHUSDT]
bucket_size_usd = 50000
window_buckets  = 50

[vpin.SOLUSDT]
bucket_size_usd = 15000
window_buckets  = 50

[thresholds]
chainlink_block_pct   = 1.0
chainlink_alert_pct   = 0.5
pyth_confidence_alert = 50.0
conflict_high         = 0.30
funding_extreme       = 0.04
funding_pause_minutes = 30
whale_min_usd         = 1000000

[heartbeat]
interval_ms = 5000

Crie rust_collector/src/main.rs estrutural:
Spawnar todas as tasks com tokio::spawn. Handler de erro por task (nao derruba processo).
SIGTERM handler para shutdown gracioso. tracing_subscriber com JSON format.

Validar: cd rust_collector && cargo check 2>&1 | tail -3
Esperado: "Finished" sem errors
```

---

## 11. RUST COLLECTOR — WEBSOCKETS BINANCE + BYBIT

```
Crie rust_collector/src/websocket/binance.rs

Streams para cada symbol:
  {sym}@kline_1m       -> OHLCV 1M (acumular para 5M/15M/1H/4H/1D)
  {sym}@aggTrade       -> trades agressivos para VPIN e Aggressor
  {sym}@depth20@100ms  -> order book L2 top 20 para Book Delta

Ao receber aggTrade:
  vpin_calc.push_trade(qty_usd, is_buyer_maker)
  aggressor_calc.push(ts_ms, qty, is_buyer_maker)

Ao receber depth20:
  book_delta_calc.push_book_snapshot(ts, bid_vol, ask_vol)
  Calcular whale_bid_wall (maior bid > threshold) e whale_ask_wall
  Atualizar hermes:orderbook:{symbol} (Redis Hash)

Ao fechar vela 1M:
  db_writer.push_ohlcv(candle)
  Acumular para timeframes maiores
  redis.xadd("hermes:market_data", "new_candle", symbol, timeframe)

Crie rust_collector/src/websocket/bybit.rs

Streams: linearInstrumentInfo.{sym} -> funding; tickers.{sym} -> OI; liquidation
Ao receber funding: calcular minutos ate proximo reset (00:00, 08:00, 16:00 UTC).
Atualizar hermes:funding_timing (Redis Hash): {funding_rate, next_reset_in_minutes, risk_level}
Se risk_level=="high": publicar FUNDING_RESET_IMMINENT em hermes:alerts

RECONEXAO AUTOMATICA: backoff exponencial 5s/10s/20s/40s/80s/160s (cap 300s).

Validar: cargo check -- sem errors em websocket/
```

---

## 12. RUST COLLECTOR — ORÁCULOS PYTH + CHAINLINK + DERIBIT + COINGLASS

```
1. oracles/pyth.rs — Loop 3s. SDK pyth-sdk com Price Feed IDs do config.
   Publicar hermes:pyth (Hash TTL 10s) e hermes:oracle_snapshot (Hash TTL 10s).
   Fallback: reqwest para hermes.pyth.network/api/latest_price_feeds se SDK falhar.

2. oracles/chainlink.rs — Loop 30s. alloy-rs, funcao latestRoundData().
   Calcular chainlink_dev_gradient_10m = (desvio_atual - desvio_10min_atras) / 10
   Publicar hermes:chainlink (Hash TTL 60s).
   Se |bybit - chainlink| > chainlink_block_pct: publicar PRICE_SANITY_FAIL em hermes:alerts

3. oracles/deribit.rs — Loop 5min. reqwest para /get_book_summary_by_currency?currency=BTC&kind=option
   Calcular: total_put_oi, total_call_oi, put_call_ratio, max_pain, iv_30d
   Publicar hermes:deribit (Hash TTL 6min). Sem API key necessaria.

4. oracles/coinglass.rs — Loop 5min. API publica Coinglass.
   Endpoints: /futures/funding-rates, /futures/longShortRatio
   Publicar hermes:coinglass (Hash TTL 6min).
   Tratar rate limiting: retry apos 60s se HTTP 429.

Validar: cargo check -- sem errors em oracles/ (esses 4 arquivos)
```

---

## 13. RUST COLLECTOR — ORÁCULOS MACRO + NEWS + ECONOMIC CALENDAR

```
1. oracles/macro_data.rs — Loop 1h. reqwest HTTP direto.
   Yahoo Finance URLs: DX-Y.NYB (DXY), SPY, ^VIX, GLD com ?interval=1h&range=5d
   Calcular correlacao Pearson rolling 96 periodos entre BTC e DXY/SPY.
   Alternative.me: https://api.alternative.me/fng/?limit=2 -> fear_greed + delta_24h
   Glassnode + CryptoQuant via API keys do .env.
   Publicar hermes:macro (Hash TTL 65min).

2. oracles/whale_alert.rs — Loop 15min.
   GET https://api.whale-alert.io/v1/transactions?min_value=1000000&start={1h_ago}
   Classificar: exchange_inflow (to.owner_type=="exchange") vs outflow.
   Merge em hermes:macro como whale_activity e whale_alert_recent.

3. oracles/etf_flows.rs — Loop 4h.
   Alpha Vantage para IBIT e FBTC. Calcular etf_flow_btc_24h_usd.
   Merge em hermes:macro.

4. oracles/news.rs — Loop 15min.
   CryptoPanic: {cryptopanic_url}?auth_token={key}&kind=news&currencies=BTC,ETH,SOL
   CoinDesk RSS: parsear XML com quick-xml crate.
   Reddit: https://www.reddit.com/r/Bitcoin/hot.json e r/CryptoCurrency/hot.json
   Publicar novos headlines em hermes:news_raw (Stream XADD TTL 2h).

5. economic_calendar.rs — Loop 4h.
   ForexFactory RSS + datas fixas hardcoded (FOMC, CPI 2a quarta/mes 13:30 UTC, NFP 1a sexta 13:30 UTC).
   Calcular current_risk_level: "normal" | "elevated" | "high"
   Publicar hermes:economic_calendar (Hash TTL 4h).
   Se evento HIGH < 120min: publicar alerta em hermes:alerts.

Validar: cargo check -- sem errors
```

---

## 14. RUST COLLECTOR — MICROESTRUTURA VPIN + BOOK DELTA + SESSION STATE

```
1. microstructure/vpin.rs
   bucket_size_usd configurado por ativo (BTC=100k, ETH=50k, SOL=15k).
   push_trade(qty_usd, is_buyer_maker): acumular por bucket.
   Fechar bucket quando bucket_vol >= bucket_size_usd.
   current_vpin() = media de |2*tau - 1| sobre window_buckets.

2. microstructure/aggressor.rs
   VecDeque com evicao por janela 30s.
   ratio() = buy_vol / total_vol. Default 0.5 se vazio.

3. microstructure/book_delta.rs
   VecDeque de (ts_ms, delta) onde delta = (bid-ask)/(bid+ask).
   velocity() = slope linear das ultimas N amostras.

4. metrics/conflict_score.rs
   compute(ml_direction, ml_confidence, volume_buy, volume_total, poly_bull_prob) -> f64
   technical_signal = ml_direction * ml_confidence
   flow_signal = (volume_buy / volume_total) * (2*poly_bull_prob - 1)
   resultado = (technical_signal - flow_signal).abs()

5. metrics/session_state.rs
   Determinar sessao baseado em hora UTC:
   00-08: "asian" (conf_modifier=-0.05, size_modifier=1.0 BTC/ETH, 0.7 SOL)
   08-10: "london_open" (trending favorito)
   10-13: "london" (normal)
   14-17: "london_ny_overlap" (melhor janela)
   17-19: "ny_book_close" (size_modifier=0.7)
   19-21: "ny_post" (conf_modifier=-0.02)
   21-24: "asian_pre" (conf_modifier=-0.03)

   Verificar pausas totais:
   - Funding reset +-30min SE funding_rate > 0.04% -> pause
   - Domingo 21:00-23:30 UTC -> pause
   - economic_calendar.current_risk_level == "high" -> pause

   Publicar hermes:session_state (Hash TTL 90s) a cada 60s.

A cada 5s: publicar microestrutura completa:
   HSET hermes:microstructure:{sym.lower()} (TTL 10s): vpin, buy_sell_aggressor_ratio, book_delta_velocity, absorption_score, micro_slope, movement_energy, updated_at_ms
   XADD hermes:microstructure (maxlen 1000): dados para TimescaleDB

Validar: cargo check -- sem errors em microstructure/ e metrics/
```

---

## 15. RUST COLLECTOR — GRPC SERVER + DB WRITER + ALERTAS

```
1. grpc_server.rs
   Implementar CollectorDataServer do proto gerado pelo tonic-build.
   Usar DataCache (Arc<RwLock<DataCache>>) para dados em memoria RAM.
   Metodos: get_latest_ohlcv, get_microstructure, get_oracle_snapshot, stream_ticks.
   Nao bater no banco para cada request gRPC -- ler do cache em memoria.

2. db_writer.rs
   BatchDbWriter com ohlcv_buffer e micro_buffer.
   Flush a cada 1000ms (tokio::time::interval).
   Usar COPY para microstructure_history (alta frequencia).
   Usar INSERT ... ON CONFLICT DO UPDATE para ohlcv.

3. alerts/degradation.rs
   Enum Alert com variantes: OracleOffline, OracleBothOffline, PriceSanityFail,
   SpreadAnomaly, WhaleInflow, FundingResetImminent, EconomicEventUpcoming,
   PauseWindowActive, ConflictScoreHigh.
   Funcao publish_alert: XADD hermes:alerts maxlen 500.
   Publicar hermes:collector:heartbeat (SET TTL 10s) a cada 5s.

Validar: cd rust_collector && cargo build --release 2>&1 | tail -3
Esperado: "Finished release target" sem errors
```

---

## 16. RUST EXECUTOR — CARGO.TOML + SAFETY STATE MACHINE + HEARTBEAT

```
Crie rust_executor/Cargo.toml:
Dependencias: tokio, serde, serde_json, redis, reqwest, tonic, prost,
              tracing, tracing-subscriber, anyhow, chrono, uuid,
              tokio-postgres, deadpool-postgres
Sem pyth-sdk e alloy (Executor nao consulta contratos diretamente).

Crie rust_executor/src/state_machine/safety_states.rs:

pub enum SafetyState { Normal, TacticalMode, FailsafeMode, PanicMode }

pub struct SafetyStateMachine {
    current_state: SafetyState,
    tactical_threshold_s: u64,   // 60s
    failsafe_threshold_s: u64,   // 300s
    last_hermes_seen_ms: u64,
}

impl SafetyStateMachine {
    pub fn is_trading_allowed(&self) -> bool {
        !matches!(self.current_state, SafetyState::PanicMode | SafetyState::FailsafeMode)
    }
    pub fn requires_high_confidence(&self) -> bool {
        self.current_state == SafetyState::TacticalMode
    }
    pub async fn update(&mut self, redis: &mut impl AsyncCommands) {
        let heartbeat: Option<String> = redis.get("hermes:heartbeat").await.ok();
        match heartbeat {
            Some(_) => {
                self.last_hermes_seen_ms = current_time_ms();
                if self.current_state != SafetyState::Normal {
                    self.transition_to(SafetyState::Normal, redis).await;
                }
            }
            None => {
                let offline_s = (current_time_ms() - self.last_hermes_seen_ms) / 1000;
                let target = if offline_s >= self.failsafe_threshold_s { SafetyState::FailsafeMode }
                             else if offline_s >= self.tactical_threshold_s { SafetyState::TacticalMode }
                             else { return; };
                if target != self.current_state {
                    self.transition_to(target, redis).await;
                }
            }
        }
    }
}

Crie rust_executor/src/shared_memory/state_reader.rs:

pub struct HermesSharedState {
    pub macro_trend: String, pub regime: String,
    pub max_leverage: u32,   pub session: String,
    pub pause_windows_active: bool, pub failsafe_enabled: bool,
    pub written_at_ms: u64,  pub version: u64,
}
impl HermesSharedState {
    pub fn read() -> Option<Self> {
        std::fs::read_to_string("/dev/shm/hermes/hermes_state.json").ok()
            .and_then(|c| serde_json::from_str(&c).ok())
    }
    pub fn is_stale(&self) -> bool {
        (current_time_ms() - self.written_at_ms) / 1000 > 1800
    }
}

Validar: cd rust_executor && cargo check 2>&1 | tail -3
Esperado: "Finished" sem errors
```

---

## 17. RUST EXECUTOR — 15 VALIDAÇÕES + GUARDRAILS + ORACLE CHECK

```
Crie rust_executor/src/validation/pipeline.rs

pub async fn validate_order(signal, bybit_price, state_machine, redis, config) -> ValidationResult {

    // 1. Safety State
    if !state_machine.is_trading_allowed() { return reject("safety_state", "..."); }
    if state_machine.requires_high_confidence() && signal.confidence < 0.85 {
        return reject("tactical_mode", format!("conf {:.2} < 0.85", signal.confidence));
    }

    // 2. Staleness
    let age_ms = current_time_ms() - signal.generated_at_ms;
    let max_age = match signal.timeframe.as_str() { "15m" => 200, "30m"|"1h" => 2000, _ => 10000 };
    if age_ms > max_age { return reject("staleness", format!("{age_ms}ms")); }

    // 3. Regime
    let regime = read_regime_guardrails(redis, &config.defaults).await;
    if !regime.allow_trading { return reject("regime", regime.regime.clone()); }

    // 4. Pyth (alerta nao bloqueia)
    let pyth = read_pyth_oracle(redis, &signal.symbol).await;
    if let Some(p) = pyth {
        if ((bybit_price - p.price) / bybit_price).abs() * 100.0 > config.pyth_alert_pct {
            publish_alert(redis, "PYTH_DEVIATION_HIGH").await;
        }
    }

    // 5. Chainlink (bloqueia se > 1.0%)
    if let Some(c) = read_chainlink_oracle(redis, &signal.symbol).await {
        if ((bybit_price - c.price) / bybit_price).abs() * 100.0 > config.chainlink_block_pct {
            return reject("oracle_chainlink", "deviation > 1.0%");
        }
    }

    // 6. Session pause
    let session = read_session_state(redis).await;
    if session.pause_active { return reject("session_pause", session.pause_reason.unwrap_or_default()); }

    // 7. Economic calendar
    if read_economic_calendar(redis).await.current_risk_level == "high" {
        return reject("economic_calendar", "high impact event < 2h");
    }

    // 8. Funding timing
    if read_funding_timing(redis).await.risk_level == "high" {
        return reject("funding_timing", "reset < 30min extremo");
    }

    // 9. Daily drawdown
    if get_daily_drawdown(redis).await >= config.max_daily_drawdown_pct {
        return reject("daily_drawdown", "limite atingido");
    }

    // 10-12. Exposure + Size + Leverage (ajuste silencioso)
    let adj_exposure = calculate_corr_adjusted_exposure(redis, signal).await;
    let mut adj_size = signal.position_size_pct;
    if adj_exposure + adj_size > regime.max_total_exposure_pct {
        adj_size = (regime.max_total_exposure_pct - adj_exposure).max(0.0);
        if adj_size < 0.1 { return reject("exposure", "esgotada"); }
    }
    adj_size = adj_size.min(regime.max_position_size_pct);
    let adj_leverage = signal.leverage.min(regime.max_leverage);

    // 13. RR ratio
    if signal.rr_ratio < config.min_rr_ratio { return reject("rr_ratio", "< 2.0"); }

    // 14. Stop Loss (aplicar default se ausente, nao bloquear)
    // 15. Hardcoded rules
    let rules = check_hardcoded_rules(redis, signal).await;
    if !rules.approved { return reject("hardcoded_rules", rules.rule_triggered.unwrap_or_default()); }

    ValidationResult { approved: true, adjusted_leverage: adj_leverage,
                       adjusted_size_pct: adj_size, rejection_reason: None, rejection_layer: None }
}

Crie validation/regime_guardrails.rs: le hermes:regime_guardrails. Se TTL > 900s: usar defaults.
Crie validation/hardcoded_rules.rs: le hermes:hardcoded_rules. Verifica JSON conditions contra o sinal.

Validar: cargo check -- sem errors em validation/
```

---

## 18. RUST EXECUTOR — ORDER MANAGER + PARTIAL ENTRY + TRAILING STOP

```
Crie rust_executor/src/order/manager.rs

pub async fn process_signal(signal, validated, bybit, redis, db) -> Result<TradeRecord> {
    bybit.set_leverage(&signal.symbol, validated.adjusted_leverage).await?;

    let tranche1_size = if signal.tranche_split {
        validated.adjusted_size_pct * 0.60
    } else {
        validated.adjusted_size_pct
    };

    let order_type = if signal.urgency_level == "high" { "Market" } else { "PostOnly" };
    let order = bybit.place_order(PlaceOrderRequest {
        symbol: signal.symbol.clone(), side: signal.side.clone(),
        order_type, qty: size_to_qty(tranche1_size, signal.entry_price, validated.adjusted_leverage),
        price: Some(signal.entry_price), stop_loss: Some(signal.stop_loss),
        take_profit: Some(signal.take_profit),
    }).await?;

    let trade = TradeRecord::new(&signal, &validated, &order);
    db.insert_trade(&trade).await?;
    redis.xadd("hermes:trade_results", &[("data", serde_json::to_string(&trade)?)]).await?;

    tokio::spawn(execute_shadow_trade(signal.clone(), trade.trade_id, redis.clone(), db.clone()));

    if signal.tranche_split {
        let t2_size = validated.adjusted_size_pct * 0.40;
        let t2_price = match signal.side.as_str() {
            "BUY" => signal.entry_price * (1.0 - signal.tranche_2_trigger_pct / 100.0),
            _     => signal.entry_price * (1.0 + signal.tranche_2_trigger_pct / 100.0),
        };
        tokio::spawn(handle_tranche_2(trade.trade_id, signal.clone(), t2_size, t2_price,
                                      signal.entry_price, bybit.clone()));
    }

    tokio::spawn(monitor_position(trade.clone(), signal.clone(), bybit.clone()));
    Ok(trade)
}

Crie order/partial_entry.rs — handle_tranche_2:
Deadline = 30 minutos. Loop a cada 10s.
Expirado -> entrar a mercado.
Posicao fechada (SL) -> cancelar limit order.
Preco subiu >0.8% sem pullback -> cancelar limit, entrar a mercado.

Crie order/trailing_stop.rs — monitor_position:
breakeven_price = entry + (entry - stop_loss) para BUY.
Loop a cada 10s: verificar time-exit (M15=8h, H1=24h, H4=36h).
Breakeven: quando price >= breakeven_price -> mover SL para entry.
Trailing (pos breakeven): trail_dist = (current - entry).abs() * 0.33.
  new_sl = current - trail_dist (BUY). Se new_sl > current_sl -> atualizar.

Validar: cargo check -- sem errors em order/
```

---

## 19. RUST EXECUTOR — MODO TÁTICO + SHADOW TRADING

```
Crie rust_executor/src/tactical/scalper.rs

pub struct TacticalScalper {
    shared_state: Arc<RwLock<Option<HermesSharedState>>>,
}
impl TacticalScalper {
    pub fn should_enter(&self, ml_confidence: f64, ml_direction: &str) -> bool {
        let guard = self.shared_state.read().unwrap();
        let state = match guard.as_ref() { Some(s) => s, None => return false };
        if state.is_stale() || state.failsafe_enabled { return false; }
        if ml_confidence < 0.85 { return false; }
        matches!((ml_direction, state.macro_trend.as_str()),
            ("BUY","BULLISH") | ("BUY","trending_up") |
            ("SELL","BEARISH") | ("SELL","trending_down"))
    }
    pub fn params(&self) -> (u32, f64) { (2, 0.5) }  // (max_leverage, max_size_pct)
}

Crie rust_executor/src/shadow/paper_trading.rs

pub async fn execute_shadow(signal: &TradingSignal, live_trade_id: Uuid, db: &DbPool) {
    let shadow = ShadowTrade {
        signal_id: signal.signal_id, live_trade_id,
        symbol: signal.symbol.clone(), side: signal.side.clone(),
        entry_price: signal.entry_price,  // preco do sinal, nao de execucao real
        stop_loss: signal.stop_loss, take_profit: signal.take_profit,
        size_pct: signal.position_size_pct, opened_at: chrono::Utc::now(),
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

Validar: cd rust_executor && cargo build --release 2>&1 | tail -3
Esperado: "Finished release target" sem errors
```

---

## 20. SYSTEMD SERVICES + DEPLOY + RAG BOOTSTRAP

```
Crie scripts/install_systemd.sh:

#!/bin/bash
set -e
HERMES_DIR="${HERMES_DIR:-/opt/hermes}"
HERMES_USER="${HERMES_USER:-ubuntu}"

cd $HERMES_DIR/rust_collector && cargo build --release && echo "Collector OK"
cd $HERMES_DIR/rust_executor  && cargo build --release && echo "Executor OK"

cat > /etc/systemd/system/hermes-collector.service << 'EOF'
[Unit]
Description=Hermes Collector + Oracles (Rust)
After=network.target docker.service
ExecStartPre=/bin/bash -c 'until docker exec hermes-redis redis-cli ping | grep -q PONG; do sleep 2; done'
[Service]
Type=simple
User=HERMES_USER_PLACEHOLDER
WorkingDirectory=HERMES_DIR_PLACEHOLDER/rust_collector
ExecStart=HERMES_DIR_PLACEHOLDER/rust_collector/target/release/hermes-collector --config config.toml
Restart=always
RestartSec=5
EnvironmentFile=HERMES_DIR_PLACEHOLDER/.env
SyslogIdentifier=hermes-collector
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
CPUAffinity=0 1 2
Nice=-5
[Install]
WantedBy=multi-user.target
EOF

cat > /etc/systemd/system/hermes-executor.service << 'EOF'
[Unit]
Description=Hermes Executor Safety State Machine (Rust)
After=network.target docker.service hermes-collector.service
ExecStartPre=/bin/bash -c 'until docker exec hermes-redis redis-cli ping | grep -q PONG; do sleep 2; done'
[Service]
Type=simple
User=HERMES_USER_PLACEHOLDER
WorkingDirectory=HERMES_DIR_PLACEHOLDER/rust_executor
ExecStart=HERMES_DIR_PLACEHOLDER/rust_executor/target/release/hermes-executor --config config.toml
Restart=always
RestartSec=5
EnvironmentFile=HERMES_DIR_PLACEHOLDER/.env
SyslogIdentifier=hermes-executor
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
CPUAffinity=3 4
Nice=-10
[Install]
WantedBy=multi-user.target
EOF

sed -i "s|HERMES_DIR_PLACEHOLDER|$HERMES_DIR|g" /etc/systemd/system/hermes-*.service
sed -i "s|HERMES_USER_PLACEHOLDER|$HERMES_USER|g" /etc/systemd/system/hermes-*.service

systemctl daemon-reload
systemctl enable hermes-collector hermes-executor
echo "2 servicos systemd instalados."

Crie scripts/rag_bootstrap.py (script completo):

#!/usr/bin/env python3
"""Bootstrap RAG: simula ~15-30 dias de operacao para pre-popular ChromaDB."""
import argparse, asyncio, json, uuid, os, math, random
from datetime import datetime

async def bootstrap(months: int, symbols: list):
    import chromadb, asyncpg
    chroma = chromadb.HttpClient(host="localhost", port=8200)
    trade_mem  = chroma.get_or_create_collection("hermes_trade_memory")
    loss_autop = chroma.get_or_create_collection("hermes_loss_autopsy")
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    total = 0
    for symbol in symbols:
        rows = await db.fetch(
            "SELECT * FROM ohlcv WHERE symbol=$1 AND timeframe='30m' "
            "AND time > NOW() - $2::interval ORDER BY time",
            symbol, f"{months * 30} days"
        )
        print(f"{symbol}: {len(rows)} velas M30")
        for i in range(0, len(rows) - 20, 5):
            window = rows[i:i+20]
            regime = _estimate_regime(window)
            trade  = _simulate_trade(window)
            if trade is None:
                continue
            doc  = f"[{regime.upper()}] Trade {trade['side']} {symbol} 30m "
            doc += "WIN" if trade["pnl_pct"] > 0 else "LOSS"
            doc += f" pnl={trade['pnl_pct']:.2f}%"
            meta = {"symbol":symbol, "regime":regime, "side":trade["side"],
                    "pnl_pct":trade["pnl_pct"], "close_reason":trade["close_reason"],
                    "timestamp":window[-1]["time"].isoformat()}
            trade_mem.add(documents=[doc], metadatas=[meta], ids=[str(uuid.uuid4())])
            if trade["pnl_pct"] < 0:
                flags = _estimate_flags(window)
                if flags:
                    loss_autop.add(
                        documents=[f"[{regime.upper()}] LOSS {symbol} flags={flags}"],
                        metadatas=[{"symbol":symbol,"regime":regime,"warning_flags":flags,
                                    "timestamp":meta["timestamp"]}],
                        ids=[str(uuid.uuid4())]
                    )
            total += 1
    await db.close()
    print(f"Bootstrap concluido: {total} trades carregados.")

def _estimate_regime(window):
    closes = [r["close"] for r in window]
    if closes[-1] > closes[0] * 1.02: return "trending_up"
    if closes[-1] < closes[0] * 0.98: return "trending_down"
    return "ranging_low_vol"

def _simulate_trade(window):
    entry = window[-5]["close"]
    side  = "BUY" if window[-1]["close"] > entry else "SELL"
    future_high = max(r["high"] for r in window[-5:])
    future_low  = min(r["low"]  for r in window[-5:])
    if side == "BUY":
        pnl = (future_high - entry) / entry * 100 * random.uniform(0.3, 1.0)
    else:
        pnl = (entry - future_low) / entry * 100 * random.uniform(0.3, 1.0)
    if random.random() < 0.42:
        pnl = -abs(pnl) * 0.5
    return {"side":side, "pnl_pct":round(pnl,3),
            "close_reason":"tp_hit" if pnl > 0 else "sl_hit"}

def _estimate_flags(window):
    flags = []
    vols = [r["volume"] for r in window]
    if vols[-1] < vols[-5] * 0.6:
        flags.append("low_volume_at_entry")
    return flags

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--months", type=int, default=3)
    p.add_argument("--symbols", nargs="+", default=["BTCUSDT","ETHUSDT"])
    args = p.parse_args()
    asyncio.run(bootstrap(args.months, args.symbols))

Validar: python3 scripts/rag_bootstrap.py --help
Esperado: usage sem erro
```

---

## 21. DOCKER COMPOSE — STACK FINAL (7 CONTAINERS)

```
Crie docker-compose.yml.
RUST SERVICES SAO SYSTEMD — NAO incluir no Docker.

7 containers:
  redis, timescaledb, chromadb, ml-engine, hermes-orchestrator, prometheus, grafana

redis:
  image: redis:7-alpine
  command: --appendonly yes --appendfsync everysec --maxmemory 4gb --maxmemory-policy allkeys-lru
  volumes: redis_data:/data
  healthcheck: redis-cli ping

timescaledb:
  image: timescale/timescaledb-ha:pg16
  environment: POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
  volumes: postgres_data:/home/postgres/pgdata/data
  healthcheck: pg_isready

chromadb:
  image: chromadb/chroma:latest
  volumes: chromadb_data:/chroma/chroma
  ports: "8200:8000"

ml-engine:
  build: ./ml_engine
  volumes: ml_models:/app/models
  ports: "8000:8000"
  healthcheck: curl -f http://localhost:8000/health
  depends_on: redis(healthy), timescaledb(healthy)

hermes-orchestrator:
  build: ./hermes_orchestrator
  volumes: /dev/shm/hermes:/dev/shm/hermes
  depends_on: redis(healthy), timescaledb(healthy), chromadb(healthy), ml-engine(healthy)

prometheus:
  image: prom/prometheus:latest
  volumes: ./prometheus.yml:/etc/prometheus/prometheus.yml
  ports: "9090:9090"

grafana:
  image: grafana/grafana:10-ubuntu
  volumes: grafana_data:/var/lib/grafana, ./grafana/dashboards:/etc/grafana/provisioning/dashboards, ./grafana/datasources:/etc/grafana/provisioning/datasources
  ports: "3000:3000"
  environment: GF_SECURITY_ADMIN_PASSWORD

volumes: postgres_data, redis_data, chromadb_data, grafana_data, ml_models
networks: hermes-net (bridge)

Validar: docker compose config --quiet && echo "COMPOSE VALID"
docker compose config | grep "container_name" | sort
Esperado: exatamente 7 containers
```

---

## 22. GRAFANA DASHBOARDS — 4 PAINÉIS

```
Crie grafana/datasources/timescaledb.yml para provisioning automatico.
Crie grafana/dashboards/dashboard.yml com scan_dir.

1. hermes_main.json — Operacional
   PnL acumulado (time series) | Trades abertos (table, 10s refresh)
   Heartbeats 4 componentes (stat verde/vermelho via Redis GET)
   Regime atual (stat, cor por regime) | Conflict Score BTC/ETH (gauge 0-1)
   VPIN BTC/ETH (gauge) | Session State | Latencia ML | Alertas (log panel)
   Win Rate 7d | Economic Calendar proximas 24h

2. hermes_autopsy.json — Aprendizado
   Autopsias recentes (table): symbol, warning_flags, poc_entry_quality, conflict_score
   Distribuicao de flags (bar chart): SELECT * FROM loss_autopsy_patterns
   Regras codificadas (table): SELECT * FROM hardcoded_rules_effectiveness WHERE active=true
   Win Rate com RAG vs sem RAG | Autopsy Pattern Match Rate 30d

3. hermes_session.json — Sessoes de Mercado
   Win Rate por Sessao (bar): SELECT * FROM session_performance_analysis
   PnL por hora UTC x dia da semana (heatmap)
   Shadow vs Live (time series sobrepostos): SELECT * FROM shadow_vs_live ORDER BY week
   Slippage cost por semana (bar)

4. hermes_correlations.json — Correlacoes
   BTC-ETH corr 4h/1h (time series) | ETH/BTC ratio e slope
   BTC Dominance | BTC/DXY corr | BTC/SPY corr
   VIX com zonas coloridas (<15 verde, 15-30 amarelo, >30 vermelho)
   Correlation Modifier por trade (bar +/-)

Validar: docker compose up -d grafana && sleep 10
curl http://localhost:3000/api/health
Esperado: {"database":"ok"}
```

---

---

## 23. HERMES MCP — POSTGRESQL SERVER + HERMES COMO MCP SERVER

```
Configure a integração MCP no Hermes Agent para dois casos de uso essenciais.

CASO 1 — Hermes como CLIENTE MCP (PostgreSQL/TimescaleDB)
Arquivo: ~/.hermes/config.yaml (ou /opt/hermes/hermes_orchestrator/hermes_config.yaml)

mcp_servers:
  hermes_db:
    command: "npx"
    args:
      - "-y"
      - "@modelcontextprotocol/server-postgres"
      - "postgresql://hermes:${DB_PASSWORD}@localhost:5432/hermesdb"
    tools:
      include: [query]       # Apenas queries SELECT — seguro para o agente
      resources: false
      prompts: false
    timeout: 10              # 10s timeout para queries (suficiente para analytics)
    connect_timeout: 5

Instalar a dependência MCP no ambiente do Hermes:
  cd ~/.hermes/hermes-agent
  uv pip install -e ".[mcp]"
  npm install -g @modelcontextprotocol/server-postgres

Verificar conexão:
  hermes chat
  > Use a ferramenta mcp_hermes_db_query para consultar: SELECT COUNT(*) FROM trades;

Esperado: resposta com contagem de trades.

QUERIES QUE HERMES DEVE USAR AUTOMATICAMENTE:
Adicionar ao system_m30plus.txt (prompts do Hermes):

"Você tem acesso ao banco de dados via mcp_hermes_db_query. Use quando necessário:
- SELECT * FROM loss_autopsy_patterns WHERE ml_regime = '{regime_atual}' ORDER BY occurrences DESC LIMIT 10;
- SELECT * FROM session_performance_analysis WHERE symbol = '{symbol}';
- SELECT rule_name, accuracy_pct, rule_condition_json FROM hardcoded_rules WHERE active = true;
- SELECT * FROM shadow_vs_live ORDER BY week DESC LIMIT 4;
Consulte o banco quando precisar de estatísticas históricas que complementem o RAG."


CASO 2 — Hermes como SERVIDOR MCP (alertas e controle externo)
Permite que o Rust Executor e ferramentas externas usem os canais do Hermes (Telegram, Discord).

Inicialização do servidor MCP do Hermes:
  hermes mcp serve

Para iniciar automaticamente como serviço systemd:
cat > /etc/systemd/system/hermes-mcp-server.service << EOF
[Unit]
Description=Hermes MCP Server (messaging bridge)
After=hermes-orchestrator.service
Requires=hermes-orchestrator.service

[Service]
Type=simple
User=ubuntu
ExecStart=/home/ubuntu/.hermes/hermes-agent/venv/bin/hermes mcp serve
Restart=always
RestartSec=10
SyslogIdentifier=hermes-mcp-server

[Install]
WantedBy=multi-user.target
EOF

systemctl enable --now hermes-mcp-server

Para que o Rust Executor use o Hermes MCP Server para alertas críticos,
adicionar em rust_executor/config.toml:
[hermes_mcp]
enabled = true
hermes_mcp_command = "hermes"
hermes_mcp_args = ["mcp", "serve"]

Adicionar dependência em rust_executor/Cargo.toml:
# cliente MCP para stdio (usar rmcp crate ou implementar protocolo simples)
rmcp = { version = "0.1", optional = true }

Alternativamente (mais simples): o Rust Executor pode usar o Redis hermes:alerts
e um serviço Python separado lê o stream e envia via Hermes MCP Server.
Implementar scripts/mcp_alert_bridge.py:

  import asyncio, redis, subprocess, json
  
  async def bridge():
      r = redis.Redis(host="localhost", port=6379)
      # Ler alertas críticos do Redis e enviar via hermes mcp
      while True:
          msgs = r.xread({"hermes:alerts": "$"}, block=5000)
          for _, events in msgs:
              for _, data in events:
                  alert = json.loads(data.get(b"data", b"{}"))
                  if alert.get("severity") in ["critical", "high"]:
                      # Enviar via hermes CLI
                      subprocess.run(["hermes", "send",
                                      f"telegram:{TELEGRAM_CHAT_ID}",
                                      alert.get("message", str(alert))])
          await asyncio.sleep(0.1)
  
  asyncio.run(bridge())

FILTRAGEM DE SEGURANÇA (importante para o banco de dados):
O PostgreSQL MCP server recebe apenas a tool "query".
Adicionar ao system_m30plus.txt a instrução:
"NUNCA execute queries que modifiquem dados (INSERT, UPDATE, DELETE, DROP).
Use apenas SELECT para consultas analíticas."

O Hermes respeita as instruções do prompt — com include: [query], o MCP server
já limita os comandos disponíveis automaticamente.

DYNAMIC TOOL DISCOVERY:
Se o schema do banco mudar (novas tabelas/views), Hermes detecta automaticamente
via notifications/tools/list_changed sem necessidade de restart.
Recarregar manualmente se necessário: /reload-mcp dentro do chat do Hermes.

Validar Caso 1:
hermes chat --no-interactive --command "mcp_hermes_db_query SELECT regime, COUNT(*) as trades, ROUND(AVG(pnl_pct),3) as avg_pnl FROM trades WHERE status='closed' GROUP BY regime ORDER BY trades DESC"
Esperado: tabela com performance por regime.

Validar Caso 2:
systemctl is-active hermes-mcp-server && echo "MCP Server ATIVO"
Esperado: ATIVO
```


## 24. CHECKLIST DE VALIDAÇÃO FINAL

```
Execute TODAS as validacoes em ordem. Corrigir qualquer erro antes de continuar.

=== PYTHON ===
find ml_engine hermes_orchestrator -name "*.py" ! -path "*__pycache__*" \
  -exec python3 -m py_compile {} \; && echo "Sintaxe Python OK"

python3 -c "
from ml_engine.cex_intelligence.models.timeseal import TimeSeal
t = TimeSeal()
fields = list(t.__dataclass_fields__.keys())
required = ['movement_energy', 'poc_price', 'poc_entry_quality',
            'next_funding_reset_min', 'session_state', 'tranche_split',
            'hardcoded_rules_applied', 'correlation_adjusted_exposure_pct',
            'chainlink_dev_gradient_10m', 'news_impact_score',
            'whale_activity', 'economic_event_near']
missing = [f for f in required if f not in fields]
print(f'TimeSeal: {len(fields)} campos. Missing: {missing}')
"
Esperado: 90+ campos, missing=[]

python3 -c "from ml_engine.nexus.correlation_modifier import CorrelationConfidenceModifier; print('OK')"
python3 -c "from ml_engine.nexus.volume_profile import VolumeProfileCalculator; print('OK')"
python3 -c "from ml_engine.nexus.sentiment_scorer import NewsSentimentScorer; print('OK')"
python3 -c "from hermes_orchestrator.src.loss_autopsy import LossAutopsyEngine; print('OK')"
python3 -c "from hermes_orchestrator.src.rag_manager import HermesRAGManager; print('OK')"
python3 -c "from hermes_orchestrator.src.hardcoded_rules_engine import HardcodedRulesEngine; print('OK')"

=== RUST ===
cd rust_collector && cargo check 2>&1 | grep "^error" | wc -l
Esperado: 0

cd ../rust_executor && cargo check 2>&1 | grep "^error" | wc -l
Esperado: 0

=== DOCKER ===
docker compose config --quiet && echo "COMPOSE VALID"
docker compose config | grep "container_name" | sort
Esperado: 7 containers

=== BANCO DE DADOS ===
docker compose up -d timescaledb && sleep 15
docker exec -i hermes-db psql -U hermes hermesdb < scripts/init_db.sql
docker exec hermes-db psql -U hermes hermesdb -c "\dt" | grep -c "TABLE"
Esperado: >= 14

docker exec hermes-db psql -U hermes hermesdb -c "\d trades" | \
  grep -E "session_at_entry|poc_entry_quality|vpin_at_entry|tranche_split|hardcoded_rules"
Esperado: 5+ colunas

docker exec hermes-db psql -U hermes hermesdb -c "\dv" | \
  grep -E "session_perform|shadow_vs_live|autopsy_patterns|rules_effect"
Esperado: 4 views

=== REDIS APOS COLLECTOR ===
sudo systemctl start hermes-collector && sleep 15

redis-cli HGETALL hermes:microstructure:btcusdt | grep vpin
Esperado: vpin com valor numerico

redis-cli HGETALL hermes:oracle_snapshot | grep pyth_price
Esperado: pyth_price com valor

redis-cli HGETALL hermes:session_state | grep session
Esperado: session com nome da sessao atual

redis-cli HGETALL hermes:regime_guardrails | grep max_leverage
Esperado: max_leverage com valor numerico (vem do ML Engine)

redis-cli HGETALL hermes:economic_calendar | grep current_risk_level
Esperado: current_risk_level presente

redis-cli HGETALL hermes:funding_timing | grep risk_level
Esperado: risk_level presente

=== GRPC ===
grpcurl -plaintext localhost:50051 list
Esperado: collector.CollectorData

=== SHARED MEMORY (apos Hermes inicializar ~2min) ===
cat /dev/shm/hermes/hermes_state.json
Esperado: JSON valido com macro_trend, regime, version

=== CHROMADB ===
curl -s http://localhost:8200/api/v1/collections | python3 -c "
import sys, json
d = json.load(sys.stdin)
names = [c['name'] for c in d]
required = ['hermes_trade_memory', 'hermes_loss_autopsy']
missing = [c for c in required if c not in names]
print('ChromaDB collections:', names)
print('Missing:', missing)
"

=== RAG BOOTSTRAP ===
python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT
Esperado: "Bootstrap concluido: N trades carregados."

=== SYSTEMD ===
systemctl is-active hermes-collector && echo "hermes-collector ATIVO"
systemctl is-active hermes-executor  && echo "hermes-executor ATIVO"

=== MCP INTEGRATION ===
# Verificar PostgreSQL MCP server instalado:
npx @modelcontextprotocol/server-postgres --version 2>/dev/null && echo "PostgreSQL MCP OK" || echo "Instalar: npm install -g @modelcontextprotocol/server-postgres"

# Verificar hermes mcp serve funciona:
timeout 3 hermes mcp serve 2>&1 | head -3 || echo "hermes mcp serve requer hermes instalado"

# Verificar servico MCP bridge ativo (se configurado):
systemctl is-active hermes-mcp-server 2>/dev/null || echo "hermes-mcp-server nao configurado ainda (opcional)"

=== CONTAGEM FINAL ===
find . \( -name "*.rs" -o -name "*.py" -o -name "*.proto" \
         -o -name "*.toml" -o -name "*.yml" -o -name "*.sql" \
         -o -name "*.sh" \) \
  | grep -v "__pycache__" | grep -v "target/" | wc -l
Esperado: > 80 arquivos

=== RESUMO ESPERADO ===
Python: TimeSeal 90+ campos, todos modulos importando
Rust: 2 crates compilando sem errors
Docker: 7 containers (Rust sao systemd)
TimescaleDB: 14+ tabelas, 4 views, 10+ novas colunas em trades
Redis: microstructure, oracle_snapshot, session_state, regime_guardrails, calendar publicando
gRPC: Collector server em :50051
Systemd: hermes-collector e hermes-executor ativos
ChromaDB: 2 colecoes com dados do rag_bootstrap
Grafana: :3000 com 4 dashboards
ML Engine: /health ok

Sistema pronto para TESTNET + PAPER TRADING.
Verificar: BYBIT_TESTNET=true, PAPER_TRADING=true no .env
```

---

*Hermes Trading System — Blueprint de Codificacao para Antigravity IDE*
*4 Componentes: Nous Research Hermes Agent · Python ML (3 arquivos base) · Rust Collector (dados + 12 oraculos) · Rust Executor (safety + execucao)*
*Redis+AOF · gRPC (tonic/prost) · /dev/shm · PostgreSQL/TimescaleDB · ChromaDB · Grafana*
*Exchange: Bybit Perpetuals · Oraculos: Pyth SDK Rust (primario) · Chainlink alloy-rs (backup)*
