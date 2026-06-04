# HERMES TRADING SYSTEM
## Manual Completo — Sistema Autônomo de Trading 24/7

> **4 Componentes: Hermes Agent · ML Engine · Rust Collector · Rust Executor**
> Bybit Perpetuals · BTC · ETH · SOL · Alta Resiliência · Aprendizado Contínuo

---

## ÍNDICE

1. Visão do Sistema
2. Arquitetura Final — 4 Componentes
3. Hermes Agent e Sub-Agentes
4. ML Engine
5. Rust Collector — Dados, Oráculos e Microestrutura
6. Rust Executor — Safety State Machine
7. Rede de Oráculos Integrada no Rust
8. Notícias e Sentimento sem Framework Externo
9. Comunicação — Redis, gRPC e Shared Memory
10. TimeSeal — O Sinal Canônico
11. Banco de Dados
12. Estratégias Operacionais
13. Session Awareness e Janelas de Pausa
14. Entrada em Tranches e Volume Profile
15. Aprendizado Contínuo e Self-Improvement
16. RAG — Inicialização com Dados Históricos (Bootstrap)
17. Shadow Paper Trading Paralelo
18. Gestão de Falhas e Degradação Graciosa
19. Monitoramento e Observabilidade
20. Requisitos e Instalação
21. Configuração de Variáveis (.env)
22. Fase de Treinamento — Testnet
23. Fase de Produção — Live Trading
24. Operação com Saldo Pequeno
25. Referência Rápida de Comandos
26. Glossário

---

## 1. VISÃO DO SISTEMA

O Hermes Trading System é uma plataforma de trading algorítmico autônomo 24/7 em contratos perpétuos na Bybit. Combina inteligência artificial, machine learning e execução Rust em **4 componentes** com responsabilidades bem definidas.

O coração é **Hermes**, um agente de IA sobre a arquitetura Nous Research Hermes Agent (https://hermes-agent.nousresearch.com/docs). Hermes não é um bot de threshold — é um gestor autônomo que analisa dezenas de fontes, debate com Sub-Agentes internos, consulta memória histórica e decide com alta convicção.

Os **Rust Bots** — Collector e Executor — são ferramentas sem identidade: coletam todos os dados externos (incluindo todos os oráculos), executam com velocidade de microsegundos e mantêm a segurança do capital mesmo quando Hermes estiver offline.

### Sobre o Trading Agents (TauricResearch)

O framework externo foi **descartado**. O ponto forte que ele oferecia (notícias e sentimento) é coberto internamente: Rust Collector coleta headlines, ML Engine processa com VADER + keywords (Haiku apenas para eventos de alto impacto). Resultado: 5-10x mais barato em LLM, zero dependência externa.

### Princípios

- **Qualidade acima de conservadorismo**: só operar com alta certeza. Alta convicção justifica tamanho maior.
- **Consenso multi-camada**: ML + microestrutura + sentimento + derivativos + on-chain + macro + RAG.
- **Resiliência em camadas**: Hermes offline → Executor usa /dev/shm. Oráculo offline → outros cobrem.
- **Aprendizado orgânico**: cada loss vira autopsia, autopsia alimenta RAG, padrões viram regras no Executor.

---

## 2. ARQUITETURA FINAL — 4 COMPONENTES

```
RUST COLLECTOR (hermes-collector.service)
  WebSockets: Binance (OHLCV+Ticks+OB) · Bybit (Funding+OI+Liq)
  Oráculos HTTP (tasks tokio independentes):
    Pyth SDK Rust (3s) · Chainlink alloy-rs (30s)
    Deribit P/C+IV (5min) · Coinglass multi-exchange (5min)
    Fear&Greed (1h) · Yahoo Finance Macro (1h)
    Glassnode NUPL/Netflow (1h) · CryptoQuant Reserve (1h)
    Alpha Vantage ETF flows (4h) · Whale Alert (15min)
    CryptoPanic + CoinDesk RSS + Reddit (15min)
    Economic Calendar ForexFactory (4h)
  Microestrutura tick-level (5s): VPIN(por ativo) · Aggressor · Book Delta · Absorption
  Métricas derivadas: Conflict Score · Session State · Funding Countdown
  → Escreve: PostgreSQL/TimescaleDB + Redis Streams
  → Serve: gRPC Server (dados alta frequência → ML Engine)
         ↓ PostgreSQL + Redis + gRPC
  ┌──────────────────────┐    ┌─────────────────────────┐
  │   ML ENGINE (Docker) │    │  HERMES AGENT (Docker)  │
  │                      │    │                         │
  │  gen_12 + gen_02_v2  │    │  Nous Research Agent    │
  │  Polars + DuckDB     │    │  Sub-Agentes (paralelos):│
  │  100+ features       │    │   · Técnico (sem briefing)│
  │  Volume Profile+POC  │    │   · Sentimento+Notícias  │
  │  Sentiment Scorer    │    │   · Macro+Fundamentos    │
  │  Deribit P/C feat.   │    │  RAG Dual ChromaDB:     │
  │  Regime 8 estados    │    │   trade_memory (temporal)│
  │  Ensemble LGB+XGB+RF │    │   loss_autopsy (7 flags) │
  │  → regime_guardrails │    │  Autopsia de losses     │
  │  → news_scores       │    │  Hardcoded Rules Engine │
  │  → volume_profile    │    │  → hermes:signals       │
  └──────────────────────┘    │  → /dev/shm estado      │
                              └────────────┬────────────┘
                                           ↓ Redis + gRPC
RUST EXECUTOR (hermes-executor.service)
  Safety State Machine: NORMAL → TACTICAL → FAILSAFE → PANIC
  15 validações sequenciais antes de qualquer execução
  Oracle sanity: Pyth primary + Chainlink cross-check
  Correlation-adjusted exposure · Funding timing · Session pause
  Economic calendar block · Hardcoded Rules engine
  Partial Entry 2 tranches (60% + 40%)
  Trailing Stop · Breakeven · Time-Exit autônomos
  Modo Tático (Hermes offline, lê /dev/shm)
  Shadow Paper Trading paralelo
  → Executa na Bybit (<10ms)
```

### Por que Oráculos no Rust Collector

- **Pyth**: SDK oficial Rust (`pyth-sdk`)
- **Chainlink**: `alloy-rs` (biblioteca Ethereum em Rust)
- **Deribit, Coinglass, Fear&Greed, Whale Alert, News**: REST puras via `reqwest`
- **Yahoo Finance**: HTTP direto sem biblioteca Python
- **Reddit, CoinDesk RSS**: HTTP + `quick_xml`

Zero containers Python de oráculos. Todos os dados com timestamp sincronizado do mesmo processo.

---

## 3. HERMES AGENT E SUB-AGENTES

### Fluxo de Decisão

M30+: TimeSeal → vetos pré-LLM (<100ms) → Sub-Agentes paralelos (~1.5s) → RAG duplo → Hardcoded Rules → LLM Hermes (~2-3s). **Total: 4-6 segundos.**

M15: TimeSeal → vetos → Sub-Agente Técnico apenas → RAG → LLM Haiku. **Total: ~2-3s.**

### Os 3 Sub-Agentes

**Técnico & Fluxo**: recebe `ml_output + microstructure + cex_specific + correlation_context + volume_profile`. **NÃO recebe `ml_briefing`** — independência de perspectiva garantida. Avalia regime, momentum, energia do movimento, VPIN, POC.

**Sentimento & Notícias**: recebe `oracle_snapshot + deribit_context + macro_context + news_scores + whale_flows`. Avalia humor do mercado, notícias impactantes, P/C ratio, baleias.

**Macro & Fundamentos**: recebe `macro_context + session_context + economic_calendar`. Avalia VIX, DXY, SPY, NUPL, ETF flows, sessão atual, eventos macro próximos.

### Critérios de Aprovação (inegociáveis)

| Critério | Threshold |
|----------|-----------|
| Confidence | ≥ 0.80 (M15: ≥ 0.82) |
| Setup quality | ≥ 0.82 (Ranging: ≥ 0.88) |
| Conflict Score | ≤ 0.25 |
| Liquidity Score | > 0.65 |
| Anomaly detected | false |
| RR Ratio | ≥ 2.0 |
| Funding timing | fora dos 30min se funding >0.04% |
| Session state | fora de pausa |
| Economic event | fora de 2h antes de FOMC/CPI/NFP |
| Regime | não volatile/panic |

### Sizing Adaptativo

| Condição | Tamanho |
|----------|---------|
| Confluence máxima (conf >0.88, conflict <0.10, RAG win >75%) | 2.0% |
| Normal (conf 0.82-0.88, tudo OK) | 1.5% |
| Regime weak ou conflict 0.20-0.25 | 0.8% |
| Modo degradado (oráculo ausente) | 0.5% |
| Primeira semana após reset automático | 0.5% |

### Integração MCP — Onde e Por quê

O Hermes Agent suporta MCP (Model Context Protocol) tanto como cliente quanto como servidor. No sistema de trading, dois usos são genuinamente valiosos.

**MCP Use 1 — PostgreSQL MCP Server (Hermes como cliente)**

Hermes pode consultar o TimescaleDB diretamente via SQL para análises que seriam custosas de incluir no TimeSeal a cada ciclo:

```yaml
# ~/.hermes/config.yaml
mcp_servers:
  hermes_db:
    command: "npx"
    args: ["-y", "@modelcontextprotocol/server-postgres",
           "postgresql://hermes:SENHA@localhost:5432/hermesdb"]
    tools:
      include: [query]
      resources: false
      prompts: false
```

Com isso, Hermes pode a qualquer momento do raciocínio executar queries como:
- Consultar `loss_autopsy_patterns` para entender os padrões de falha do regime atual
- Consultar `session_performance_analysis` para calibrar o confidence modifier da sessão corrente
- Consultar `hardcoded_rules` diretamente para verificar regras ativas e seus critérios
- Consultar `shadow_vs_live` para saber se o slippage real está distorcendo os resultados

Isso **complementa** (não substitui) o RAG ChromaDB: o RAG traz contexto semântico de trades similares, o PostgreSQL MCP traz dados estatísticos estruturados e atualizados em tempo real. Hermes decide quando consultar cada um.

**MCP Use 2 — Hermes como MCP Server (alertas e controle externo)**

O Hermes pode ser iniciado como servidor MCP, expondo seus canais de mensageria (Telegram, Discord, Slack) para ferramentas externas:

```bash
hermes mcp serve
```

Isso permite:
- O Rust Executor enviar alertas críticos através dos canais já configurados no Hermes, sem precisar de um bot Telegram separado no stack
- Claude Code ou Cursor interagirem com o sistema para debugging e monitoramento
- O operador controlar e consultar o sistema via qualquer cliente MCP-compatível
- Outros agentes lerem o histórico de conversas e alertas via `messages_read` e `events_poll`

**Dynamic Tool Discovery**: o Hermes detecta automaticamente mudanças nas ferramentas MCP em runtime (via notificação `notifications/tools/list_changed`), sem necessidade de restart. Útil se o schema do PostgreSQL evoluir.

**MCP Sampling**: se necessário no futuro, servidores MCP externos podem solicitar inferência LLM diretamente ao Hermes para análises especializadas — habilitado por padrão com rate limiter configurável.

**O que NÃO usar MCP para**: Redis (biblioteca Python é mais rápida e direta), ChromaDB (cliente Python tem menor latência), Bybit/Binance APIs (chamadas diretas evitam overhead de serialização), Sub-Agentes internos (asyncio.gather já resolve com menor complexidade sem overhead de protocolo).

---

## 4. ML ENGINE

### Base de Código — Reutilizar e Adaptar

| Arquivo | O que é usado |
|---------|--------------|
| `gen_12_cex_intelligence.py` | Base principal: CEX Intelligence, collectors, strategies |
| `gen_02_nexus_signal.py` | CircuitBreaker, DriftDetector, ConfidenceDecay |
| `gen_02_nexus_signal_v2.py` | CorrelationTracker, LiquidityScorer, PatternLearner (preferir esta) |

Não reescrever do zero. Adicionar: integração TimeSeal, Sentiment Scorer, Volume Profile, Deribit features, gRPC client.

### 100+ Features

Tendência (25+): EMA 9/21/50/200, ADX, Ichimoku, Donchian.
Volatilidade (15+): ATR multi-TF, Bollinger, variância rolling.
Momentum (20+): RSI, MACD, Estocástico, ROC, MFI, CCI.
Volume & Fluxo (15+): VWAP, OBV, Volume Profile (POC, VA), Delta.
Microestrutura (8+): VPIN, Aggressor, Book delta, Absorption.
Correlações (8+): BTC-ETH 1h/4h, ETH/BTC slope, SOL beta, DXY/SPY.
CEX (10+): Funding, OI delta, L/S ratio, Taker buy.
On-chain (6+): NUPL, Exchange Netflow, SOPR, Reserve.
Sentimento (7+): Fear&Greed, news_impact_score, ETF flows.
Derivativos (4+): Deribit P/C, IV 30d, Max Pain.

**Energia do Movimento:**
```python
movement_energy = atr_percentual_rank_20 * volume_ratio_atual_vs_media_20
# > 0.70: movimento vivo → entrar
# < 0.30: exaustão → evitar
```

**Volume Profile (últimos 2 dias M5):**
`poc_price`, `poc_strength`, `value_area_high/low`, `inside_value_area`, `breakout_from_va`, `poc_entry_quality`.

**Sentiment Scorer Interno:**
VADER offline (<5ms) + keyword scoring + Haiku apenas para impacto > 0.7. Sem framework externo.

### 8 Regimes e Guardrails

| Regime | Max Leverage | Max Size | Trading |
|--------|-------------|---------|---------|
| Trending_Up/Down_Strong | 8x/6x/4x | 2.0% | Sim |
| Ranging_Low_Vol | 3x | 1.0% | Sim (q≥0.88) |
| Ranging_High_Vol | 2x | 0.8% | Sim |
| Risk_On/Off | 6x / 2x | 1.5% / 1.0% | Sim |
| **Volatile/Panic/Systemic** | **0x** | **0%** | **Não** |

Publicado em `hermes:regime_guardrails` (Redis Hash, TTL 15min). Timeout 150ms → sinal neutro imediato. Backpressure LIFO: `asyncio.Queue(maxsize=1)`.

### Signal Weights

```
technical: 0.23 · microstructure: 0.12 · funding: 0.12 · orderbook: 0.10
polymarket: 0.10 · deribit: 0.08 · correlation: 0.07 · onchain: 0.06
sentiment_news: 0.07 · liquidity: 0.03 · regime: 0.02  → TOTAL: 1.00
```

---

## 5. RUST COLLECTOR

Um único binário com tasks tokio independentes. Falha em uma task não derruba o processo.

### Tasks

```
WebSocket: binance_ws (OHLCV+trades+OB) · bybit_ws (Funding+OI+Liq)

Oráculos HTTP:
  pyth (3s) · chainlink (30s) · deribit (5min) · coinglass (5min)
  fear_greed (1h) · macro_data (1h) · glassnode (1h) · cryptoquant (1h)
  etf_flows (4h) · whale_alert (15min) · news (15min) · calendar (4h)

Computação: microstructure (5s) · conflict_score (30s) · session_state (60s) · funding_countdown (60s)

Infra: grpc_server · db_writer (flush 1s) · heartbeat (5s)
```

### VPIN por Ativo

```toml
[vpin.BTCUSDT]
bucket_size_usd = 100000   # preenche em segundos com $3B+/dia
[vpin.ETHUSDT]
bucket_size_usd = 50000
[vpin.SOLUSDT]
bucket_size_usd = 15000    # menor para responsividade similar ao BTC
```

### Desvio Chainlink como Feature ML

Além do veto binário, `chainlink_dev_gradient_10m` (velocidade de crescimento do desvio) é feature ML: crescimento 0.10%→0.30% em 10min frequentemente precede pump institucional.

### gRPC Server

```protobuf
service CollectorData {
  rpc GetLatestOHLCV(OHLCVRequest) returns (OHLCVResponse);
  rpc GetMicrostructure(MicroRequest) returns (MicroResponse);
  rpc GetOracleSnapshot(OracleRequest) returns (OracleSnapshot);
  rpc StreamTicks(TickRequest) returns (stream Tick);
}
```
Fallback automático para Redis se gRPC indisponível.

---

## 6. RUST EXECUTOR — SAFETY STATE MACHINE

### Estados

| Estado | Condição | Comportamento |
|--------|----------|--------------|
| NORMAL | Hermes online | Operação completa |
| TACTICAL_MODE | Heartbeat ausente >60s | Scalps M5/M15, conf ≥0.85, size 0.5%, lev 2x |
| FAILSAFE_MODE | Heartbeat ausente >300s | Apenas manter posições abertas |
| PANIC_MODE | Bybit ou Redis offline | Cancelar tudo |

### 15 Validações Sequenciais

```
1.  Safety State OK?          → FAILSAFE/PANIC = bloquear
2.  Sinal não stale?          → M15:<200ms, M30:<2s, H4:<10s
3.  Regime permite trading?   → volatile/panic = bloquear
4.  Pyth sanity OK?           → |Bybit-Pyth| >0.5% = alerta
5.  Chainlink sanity OK?      → |Bybit-Chainlink| >1.0% = bloquear
6.  Session não em pausa?     → pausa ativa = bloquear
7.  Economic calendar OK?     → evento alto impacto <2h = bloquear
8.  Funding timing OK?        → <30min do reset + funding >0.04% = bloquear
9.  Daily drawdown OK?        → ≥5% = bloquear por 24h
10. Exposure ajustada OK?     → ajustar tamanho silenciosamente
11. Position size OK?         → clamp ao regime_limit silencioso
12. Leverage OK?              → clamp silencioso
13. RR ratio OK?              → <2.0 = bloquear
14. Stop Loss presente?       → ausente = aplicar SL default conservador
15. Hardcoded Rules OK?       → regra violada = bloquear
```

### Exposição Ajustada por Correlação

```
BTC 1.5% + ETH 1.5% com corr 0.87:
  Exposição ajustada ≈ 1.5 + (1.5 × 0.87) = 2.8% (não 3.0%)
  Em crise (corr >0.95): tratar como uma única posição
```

### Gestão Autônoma de Posições

**Partial Entry**: Tranche 1 (60%) imediato como POST_ONLY. Tranche 2 (40%) LIMIT em pullback 0.35%. Se preço sobe >0.8% sem pullback → entrar a mercado. Se SL antes → cancelar.

**Breakeven**: Ao atingir 1:1 R/R → SL movido para entry.

**Trailing Stop**: Após breakeven, cada 0.3% de lucro → SL sobe 0.2% (trava 67%).

**Time-Exit**: M15→8h, H1→24h, H4→36h → fechar a mercado.

**Modo Tático**: lê `/dev/shm/hermes/hermes_state.json`. Stale >30min → FAILSAFE automático.

**Shadow Paper Trading**: todo sinal live gera também um shadow trade simulado para medir slippage e detectar degradação.

---

## 7. REDE DE ORÁCULOS INTEGRADA NO RUST

### Preço e Sanidade

**Pyth** (SDK Rust, 3s, primário). **Chainlink** (alloy-rs, 30s, backup + cross-check).

```
Pyth OK + Chainlink OK   → confiança máxima
Pyth offline             → Chainlink assume primário
Chainlink offline        → Pyth assume primário
Ambos offline            → size -50%, alerta crítico
Ambos divergem >0.5%     → ORACLE_DIVERGENCE, bloquear execução
```

### Sentimento e Derivativos

**Polymarket** (sem key): P(bear) >65% com BUY = veto. Mudança >8% em 1h = alerta.

**Deribit** (sem key, 5min): P/C >2.5 com preço subindo = veto BUY. P/C >2.0 = reduzir conf 15%. P/C <0.70 = exuberância. P/C >1.5 com queda = capitulação (boost contrarian).

**Coinglass** (maioria sem key, 5min): Funding Binance + Bybit + OKX + dYdX agregado.

### On-Chain e Macro

**Glassnode** (free tier): NUPL >0.75 = euforia. Netflow negativo = acumulação (bullish).
**Yahoo Finance** (HTTP direto): DXY, SPY, VIX, GLD. Correlações rolling 4h.
**Alpha Vantage**: ETF flows IBIT + FBTC. >$500M/dia = bullish institucional.
**Whale Alert**: inflow = possível venda. Outflow = acumulação.

### Economic Calendar

ForexFactory RSS + datas fixas hardcoded (FOMC, CPI, NFP). Publicado em `hermes:economic_calendar` (TTL 4h). Eventos de alto impacto <2h → pausa automática de trading.

---

## 8. NOTÍCIAS E SENTIMENTO

**Camada 1 — Coleta Rust (15min)**: CryptoPanic + CoinDesk RSS + Reddit. Grava em `hermes:news_raw`.

**Camada 2 — Scoring ML**:
```python
# VADER score para todos (<5ms, offline)
# Keyword impact: bullish = ETF/institutional/halving, bearish = hack/ban/crash
# Top-3 com impact >0.7 → Haiku análise rápida (~300ms, paralelo)
# Publica: news_impact_score, news_sentiment, news_catalyst_near, top_headlines
```

**Camada 3 — Síntese Sub-Agente**: combina scores com Deribit P/C, Fear&Greed, Whale Alert.

---

## 9. COMUNICAÇÃO — REDIS, GRPC E SHARED MEMORY

### Redis Streams

| Stream / Key | TTL | Produtor → Consumidor |
|---|---|---|
| `hermes:market_data` | 30s | Collector → ML |
| `hermes:microstructure:{sym}` | 10s Hash | Collector → ML + Hermes |
| `hermes:oracle_snapshot` | 10s Hash | Collector → ML + Executor |
| `hermes:news_raw` | 2h Stream | Collector → ML |
| `hermes:news_scores` | 15min Hash | ML → Hermes |
| `hermes:volume_profile` | 5min Hash | ML → Hermes |
| `hermes:ml_signals` | 5min Stream | ML → Hermes |
| `hermes:regime_guardrails` | 15min Hash | ML → Executor |
| `hermes:hardcoded_rules` | 1h Hash | Hermes → Executor |
| `hermes:signals` | 5min Stream | Hermes → Executor |
| `hermes:trade_results` | 24h Stream | Executor → Hermes |
| `hermes:heartbeat` | SET TTL 60s | Hermes → Executor |
| `hermes:session_state` | 1min Hash | Collector → todos |
| `hermes:economic_calendar` | 4h Hash | Collector → Hermes + Executor |
| `hermes:funding_timing` | 1min Hash | Collector → Executor |
| `hermes:alerts` | 1h Stream | qualquer → Telegram |
| `hermes:emergency` | PUB/SUB | Operador → Executor |
| `hermes:shadow_trades` | 7d Stream | Executor → análise |

**Redis produção**: `appendonly yes`, `appendfsync everysec`, `maxmemory 4gb`. **Redis Sentinel**: failover automático ~10s, 1 réplica no mesmo servidor.

### gRPC

```protobuf
service ExecutorControl {
  rpc EmergencyCloseAll(EmergencyRequest) returns (EmergencyResponse);
  rpc PauseTrading(PauseRequest) returns (PauseResponse);
  rpc UpdateRegimeHint(RegimeHint) returns (Ack);
}
```
Fallback para Redis se gRPC indisponível. Transparente para todos os componentes.

### Shared Memory /dev/shm

Escrita atômica por Hermes (tmp → rename). Lida em nanosegundos pelo Rust Executor:
```json
{
  "macro_trend": "BULLISH", "regime": "trending_up", "max_leverage": 6,
  "session": "london", "pause_windows_active": false,
  "failsafe_enabled": false, "written_at_ms": 1745769750123, "version": 47
}
```

---

## 10. TIMESEAL — O SINAL CANÔNICO

JSON de 11 blocos, 90+ campos. Cada bloco tem um dono. Rust Executor lê apenas os 3 blocos que precisa.

**Blocos**: oracle_snapshot · ml_output · volume_profile · microstructure · cex_specific · correlation_context · macro_context · deribit_context · agents_analysis · rag_context · hermes_decision + execution_hints + risk_overlay.

**Campos novos nesta versão:**
```json
"oracle_snapshot": {
  "next_funding_reset_min": 312, "funding_timing_risk": "low",
  "session_state": "london", "pause_window_active": false,
  "economic_event_near": null, "chainlink_dev_gradient_10m": 0.002
},
"ml_output": { "movement_energy": 0.72, "ml_briefing": "..." },
"volume_profile": {
  "poc_price": 93800, "poc_strength": 0.38,
  "value_area_high": 94950, "value_area_low": 92800,
  "inside_value_area": false, "breakout_from_va": true,
  "poc_entry_quality": "near_poc_breakout"
},
"macro_context": {
  "news_impact_score": 0.22, "news_sentiment": "neutral_positive",
  "whale_activity": "neutral", "whale_alert_recent": false
},
"rag_context": {
  "hardcoded_rules_applied": 1, "hardcoded_rules_list": ["vpin_ranging_block_v1"]
},
"hermes_decision": {
  "tranche_split": true, "tranche_1_size_pct": 0.60,
  "tranche_2_trigger_pct": 0.35, "poc_entry_quality": "near_poc_breakout"
},
"risk_overlay": {
  "correlation_adjusted_exposure_pct": 2.8, "session_confidence_modifier": 1.0
}
```

---

## 11. BANCO DE DADOS

### Tabelas

`ohlcv` (hypertable) · `trades` (hypertable, 45+ cols) · `shadow_trades` · `signals` · `news_raw` (hypertable) · `news_scores` · `microstructure_history` (hypertable) · `volume_profile_history` · `loss_autopsy` · `hardcoded_rules` · `deribit_history` · `correlation_history` · `economic_events` · `ml_features_history`.

**Novas colunas em `trades`**: `session_at_entry`, `movement_energy_at_entry`, `poc_entry_quality`, `tranche_split`, `tranche2_executed`, `news_impact_at_entry`, `deribit_pc_at_entry`, `vpin_at_entry`, `conflict_score_at_entry`, `btc_eth_corr_at_entry`, `economic_event_near`, `funding_timing_risk`, `hardcoded_rules_applied[]`, `shadow_pnl_pct`.

### Views

`session_performance_analysis` · `shadow_vs_live` · `loss_autopsy_patterns` · `hardcoded_rules_effectiveness` · `performance_by_regime` · `daily_performance`.

---

## 12. ESTRATÉGIAS OPERACIONAIS

**Trending (Momentum + Breakout)**: `movement_energy >0.65` obrigatório. Entrar próximo ao POC ou na saída da VA com breakout confirmado. Leverage: 8x BTC / 6x ETH / 4x SOL.

**Ranging Low Vol (Reversão à Média)**: `setup_quality ≥0.88`. Entrar nas extremidades com RSI extremo + VPIN <0.30. Leverage: máximo 3x.

**Volatile/Panic**: Bloqueio total. Zero novas entradas.

### Volume Profile como Qualificador

| poc_entry_quality | Qualidade | Efeito |
|---|---|---|
| `near_poc_breakout` | Alta | Bônus de confiança |
| `poc_support` | Alta | Bônus (POC como suporte) |
| `inside_va_no_edge` | Baixa | Penalidade |
| `poc_resistance` | Baixa | Penalidade |

---

## 13. SESSION AWARENESS E JANELAS DE PAUSA

### Sessões

| Sessão | Horário UTC | Ajuste |
|--------|-------------|--------|
| Asian Pre-open | 21:30–00:00 | conf +0.03 |
| Asian | 00:00–08:00 | conf +0.05, SOL size -30% |
| London Open | 08:00–10:00 | trending favorito |
| London Core | 10:00–13:00 | parâmetros normais |
| London/NY Overlap | 14:00–17:00 | **melhor janela** |
| NY Book Close | 17:00–19:00 | size -30% |
| NY Post | 19:00–21:30 | seletividade maior |

### Pausas Automáticas

**Total (zero trades)**: Funding reset ±30min (se funding >0.04%) · FOMC: 2h antes+1h depois · CPI/NFP: 1h antes+30min depois · Domingo 21:00-23:30 UTC.

**Parcial (conf +0.05, size -50%)**: Sessão Asiática para SOL · NY Book Close · Domingo 00:00-06:00 UTC.

**Config**:
```bash
SESSION_PAUSE_ASIAN=true
SESSION_PAUSE_FUNDING_RESET=true
SESSION_PAUSE_FOMC=true
SESSION_ASIAN_EXTRA_CONF=0.05
SESSION_NY_CLOSE_SIZE_MULT=0.5
```

---

## 14. ENTRADA EM TRANCHES E VOLUME PROFILE

### Partial Entry

```
Hermes aprova: BUY BTC 1.5% a 94.280

Tranche 1 (60% = 0.90%):
  → POST_ONLY imediato → MARKET se não preencher em 30s

Tranche 2 (40% = 0.60%):
  → LIMIT em 93.950 (pullback 0.35%), aguardar 30min
  → Preço sobe >0.8% sem pullback → entrar a mercado
  → SL atingido → cancelar automaticamente

split_entry: false → 100% direto (urgência/breakout extremo)
```

### Volume Profile no Timing

- Dentro da VA sem direcionalidade → aguardar saída da VA
- Testando POC 3x → aguardar definição
- Acima da VA com pullback ao topo → entrada de alta qualidade
- POC crescente → confirmação institucional

---

## 15. APRENDIZADO CONTÍNUO E SELF-IMPROVEMENT

### Loop de Aprendizado

```
Trade fecha → Perdeu (SL) → AUTOPSIA PROGRAMÁTICA (<100ms, sem LLM)
  Flag 1: Polymarket divergia? (P(bear)>0.60 com BUY)
  Flag 2: CircuitBreaker próximo? (failure_count ≥2)
  Flag 3: Funding extremo no mesmo sentido?
  Flag 4: Drift score alto? (>0.50)
  Flag 5: VPIN alto? (>0.60)
  Flag 6: Deribit P/C divergia? (>2.0 com BUY)
  Flag 7: Conflict Score alto? (>0.30)
  → ChromaDB loss_autopsy + PostgreSQL loss_autopsy
```

### Temporal Decay

```python
score_final = cosine_similarity * exp(-dias_antigos / 30)
# Half-life 30 dias. Filtro hard: excluir >90 dias.
# Token de regime: "[TRENDING_UP] Trade BUY BTCUSDT..."
```

### Gradual Position Building — Regras Auto-Codificadas

Após 50+ autopsias com padrão (acurácia ≥78%, ≥20 ocorrências):
1. Hermes detecta padrão via `loss_autopsy_patterns`
2. Propõe regra via Telegram para aprovação
3. Operador aprova → regra em `hardcoded_rules` + `hermes:hardcoded_rules` Redis
4. Executor valida no pipeline de 15 validações automaticamente

Exemplo: "ranging + VPIN >0.55 → 82% loss" → regra `vpin_ranging_block_v1`.

### Reset Automático

Sharpe últimas 20 operações <0.80: zerar aprendizados, suspender regras com acurácia <75%, size -50% por 1 semana, alerta Telegram.

---

## 16. RAG — INICIALIZAÇÃO COM DADOS HISTÓRICOS

### Problema do Cold Start

Nas primeiras semanas, ChromaDB está vazio. O maior diferencial do sistema não funciona.

### Bootstrap Script

```bash
python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT
# Aguardar 10-30 minutos
# Resultado: 200-500 trades históricos = ~15-30 dias de operação simulada
```

O script: lê OHLCV histórico → executa ML Engine em modo replay → simula decisões do Hermes → calcula resultados → grava wins em `hermes_trade_memory`, losses com autopsia em `hermes_loss_autopsy`.

---

## 17. SHADOW PAPER TRADING PARALELO

Todo sinal aprovado gera live trade (Bybit real) + shadow trade (simulado).

**Para que serve**: medir slippage real (live vs shadow) · detectar degradação do modelo preditivo · validar mudanças de parâmetros antes de aplicar ao live.

```sql
SELECT * FROM shadow_vs_live ORDER BY week DESC LIMIT 8;
-- Se slippage_cost > 0.15% consistently: rever tipo de ordem
```

---

## 18. GESTÃO DE FALHAS E DEGRADAÇÃO GRACIOSA

```
Pyth offline         → Chainlink assume primário               Nenhum impacto
Chainlink offline    → Pyth assume primário                    Nenhum impacto
Ambos offline        → Bybit price + alerta                    size -50%
Polymarket offline   → Sem sentimento implícito                size -75%
Deribit offline      → Desativar P/C veto                      Continua
Coinglass offline    → Apenas Bybit funding                    Continua
News offline         → news_impact = 0.0 neutro                Continua
Economic Calendar    → Desativar pausa de eventos              Continua
gRPC offline         → Fallback automático Redis               Delay ~5s
Redis offline        → Rust lê /dev/shm                        Modo Tático
ChromaDB offline     → Sem RAG                                  Continua
ML Engine lento      → Sinal neutro se >150ms                  Ciclo pulado
Hermes offline >60s  → Executor Modo Tático                    Scalps conserv.
Hermes offline >5min → Executor Failsafe                       Sem novas entradas
Bybit offline        → PANIC_MODE: cancelar tudo               Parado
```

**Staleness**: M15 >200ms → descartar. M30 >2s → descartar. H4 >10s → descartar.

---

## 19. MONITORAMENTO E OBSERVABILIDADE

### 4 Dashboards Grafana

**hermes_main**: PnL acumulado, trades abertos, heartbeats (verde/vermelho), regime, Conflict Score, VPIN, session state, latência ML, alertas ativos.

**hermes_autopsy**: Autopsias recentes, distribuição de flags por regime, regras codificadas e efetividade, win rate com/sem RAG ativo.

**hermes_session**: Performance por sessão, shadow vs live (slippage), PnL por faixa horária (heatmap), eventos macro históricos.

**hermes_correlations**: BTC-ETH corr 4h/1h, BTC dominance, SOL beta, BTC/DXY, BTC/SPY, VIX com zonas coloridas.

### Alertas Telegram

| Evento | Urgência |
|--------|---------|
| Trade executado / tranche 2 | Normal |
| Trade fechado SL + flags autopsia | Alta |
| Janela de pausa ativada | Normal |
| Evento macro em <2h | Alta |
| Nova regra codificada proposta | Alta |
| Daily drawdown >3% | Alta |
| Hermes heartbeat perdido | Crítico |
| Modo Tático ativado | Crítico |
| Daily drawdown >5% (suspensão) | Crítico |
| Regime PANIC/SYSTEMIC | Crítico |
| Redis offline | Crítico |

---

## 20. REQUISITOS E INSTALAÇÃO

### Hardware

Mínimo (paper): 4 vCPU, 16GB RAM, 100GB NVMe, Ubuntu 24.04 LTS, <20ms para Bybit.
Recomendado (produção): 8 vCPU, 32GB RAM, 200GB NVMe, uptime ≥99.9%.

### Instalação

```bash
# Sistema base
sudo apt update && sudo apt upgrade -y
sudo apt install -y build-essential curl git pkg-config libssl-dev   python3.11 python3.11-venv python3-pip chrony protobuf-compiler htop jq
sudo systemctl enable --now chrony  # NTP crítico para timestamps

# Docker
curl -fsSL https://get.docker.com | sudo bash
sudo usermod -aG docker $USER && newgrp docker

# Rust com suporte gRPC
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source ~/.cargo/env

# protoc para .proto files
curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v25.3/protoc-25.3-linux-x86_64.zip
sudo unzip protoc-25.3-linux-x86_64.zip -d /usr/local bin/protoc
```

### Sequência de Deploy

```bash
git clone https://github.com/seu-usuario/hermes-trading.git /opt/hermes
cd /opt/hermes && cp .env.example .env && nano .env

sudo mkdir -p /dev/shm/hermes && sudo chown ubuntu:ubuntu /dev/shm/hermes

docker compose up -d redis timescaledb chromadb
# aguardar healthchecks...
docker exec -i hermes-db psql -U hermes hermesdb < scripts/init_db.sql

# RAG Bootstrap ANTES do primeiro paper trading (10-30 min)
python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT

docker compose up -d
sudo bash scripts/install_systemd.sh
sudo systemctl start hermes-collector && sleep 5
sudo systemctl start hermes-executor

bash scripts/health_check.sh
```

---

## 21. CONFIGURAÇÃO DE VARIÁVEIS (.env)

```bash
# EXCHANGE
BYBIT_API_KEY=sua_chave
BYBIT_API_SECRET=seu_secret
BYBIT_TESTNET=true            # SEMPRE true para começar
BINANCE_API_KEY=chave         # apenas dados de mercado
BINANCE_API_SECRET=secret

# ORÁCULOS DE PREÇO
PYTH_HERMES_URL=https://hermes.pyth.network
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
ANTHROPIC_API_KEY=sua_key
GROQ_API_KEY=alternativa_mais_barata
LLM_MODEL_M15=claude-haiku-4-5
LLM_MODEL_M30PLUS=claude-sonnet-4-6
LLM_MODEL_SUBAGENTS=claude-haiku-4-5
LLM_MODEL_AUTOPSY=claude-haiku-4-5
LLM_INFERENCE_TIMEOUT_MS=150

# BANCO
DB_PASSWORD=senha_forte
DATABASE_URL=postgresql://hermes:${DB_PASSWORD}@timescaledb:5432/hermesdb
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
HERMES_HEARTBEAT_INTERVAL_S=30
HERMES_TACTICAL_TIMEOUT_S=60
HERMES_FAILSAFE_TIMEOUT_S=300

# ALERTAS
TELEGRAM_BOT_TOKEN=token
TELEGRAM_CHAT_ID=chat_id
GRAFANA_PASSWORD=senha
```

---

## 22. FASE DE TREINAMENTO — TESTNET

**Semanas 1-2**: Coletar 2.000+ velas OHLCV. Executar `rag_bootstrap.py`. Verificar distribuição saudável dos sinais.

**Semanas 3-4**: Paper trading BTC. 20+ trades completos. Ratio saudável: 1 trade para cada 4-6 sinais ML.

**Semanas 5-6**: Adicionar ETH. Verificar Correlation Modifier e Shadow Trading.

**Semanas 7-8**: Stress test — derrubar cada componente, testar Modo Tático, verificar recovery.

### Métricas para Avançar

| Métrica | Threshold |
|---------|-----------|
| Win Rate | >54% |
| Profit Factor | >1.4 |
| Sharpe Ratio | >1.2 |
| Max Drawdown | <10% |
| Uptime | >99.5% |
| Shadow vs Live | divergência <0.15% |
| Autopsy pattern match rate | >35% |
| Testes Modo Tático | ≥2 com recovery limpa |

---

## 23. FASE DE PRODUÇÃO — LIVE TRADING

**Ativação**: `BYBIT_TESTNET=false`, `PAPER_TRADING=false`. API keys mainnet.

**Primeiras 2 semanas live**: size máximo 0.5%, exposição máxima 3%.

**Progressão para SOL**: 100+ trades live BTC+ETH com Sharpe >1.5 e Win Rate >56%.

**Proteção de capital**:
- Drawdown diário >3%: size automático -50% por 24h
- Drawdown diário >5%: suspensão automática 24h
- Drawdown semanal >10%: suspensão 72h + revisão manual

---

## 24. OPERAÇÃO COM SALDO PEQUENO

**Abaixo de $500**: BTC apenas, leverage 3x, tamanho 0.5%, `PARTIAL_ENTRY_ENABLED=false`.
**$500-$2.000**: Adicionar ETH após 30 trades BTC. Tamanho 1.0%, leverage 5x.
**Acima de $2.000**: Parâmetros normais. SOL após validação.

**Funding como custo real**:
```
Leverage 5x + funding 0.04% a cada 8h = 0.6%/dia de custo
1 semana mantendo posição = 4.2% de custo de funding
```

Configuração para capital pequeno:
```bash
TIME_EXIT_HOURS_M15=4    # fechar mais rápido
TIME_EXIT_HOURS_H4=18
MIN_RR_RATIO=2.5         # RR maior compensa funding
```

---

## 25. REFERÊNCIA RÁPIDA DE COMANDOS

```bash
# STATUS
docker compose ps
systemctl status hermes-collector hermes-executor
bash scripts/health_check.sh

# LOGS
journalctl -u hermes-collector -f
journalctl -u hermes-executor -f
docker logs hermes-orchestrator -f --tail 100
docker logs hermes-ml-engine -f --tail 50

# REDIS DEBUG
redis-cli HGETALL hermes:regime_guardrails
redis-cli HGETALL hermes:microstructure:btcusdt
redis-cli HGETALL hermes:oracle_snapshot
redis-cli HGETALL hermes:session_state
redis-cli HGETALL hermes:economic_calendar
redis-cli HGETALL hermes:funding_timing
redis-cli GET hermes:heartbeat
redis-cli XREVRANGE hermes:ml_signals + - COUNT 1
redis-cli XREVRANGE hermes:signals + - COUNT 3

# BANCO
docker exec hermes-db psql -U hermes hermesdb -c \
  "SELECT SUM(pnl_usdt), COUNT(*), AVG(pnl_pct) FROM trades WHERE status='closed';"
docker exec hermes-db psql -U hermes hermesdb -c "SELECT * FROM session_performance_analysis;"
docker exec hermes-db psql -U hermes hermesdb -c "SELECT * FROM shadow_vs_live ORDER BY week DESC LIMIT 8;"
docker exec hermes-db psql -U hermes hermesdb -c "SELECT * FROM loss_autopsy_patterns;"
docker exec hermes-db psql -U hermes hermesdb -c "SELECT rule_name, accuracy_pct, active FROM hardcoded_rules WHERE active=true;"

# SHARED MEMORY
cat /dev/shm/hermes/hermes_state.json

# ML ENGINE
curl http://localhost:8000/health
curl http://localhost:8000/regime
curl -X POST http://localhost:8000/retrain

# RAG BOOTSTRAP
python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT

# EMERGÊNCIA
redis-cli PUBLISH hermes:emergency '{"action":"close_all","reason":"manual"}'
grpcurl -plaintext localhost:50052 executor.ExecutorControl/EmergencyCloseAll
redis-cli SET hermes:trading_paused "true" EX 3600

# RESTART
cd /opt/hermes && bash scripts/deploy.sh
docker compose restart hermes-orchestrator
sudo systemctl restart hermes-collector
sudo systemctl restart hermes-executor
```

---

## 26. GLOSSÁRIO

| Termo | Definição |
|-------|-----------|
| TimeSeal | JSON canônico de 11 blocos, 90+ campos, trafega entre todos os componentes |
| VPIN | Volume-Synchronized Probability of Informed Trading — >0.60 = trader informado presente |
| Conflict Score | abs(Sinal ML - Sinal Fluxo Rust) — >0.25 = não operar |
| RAG | Retrieval-Augmented Generation — memória histórica de trades para enriquecer decisões |
| Temporal Decay | Peso dos trades: exp(-dias/30). Half-life 30 dias |
| Autopsia | 7 verificações programáticas pós-loss (<100ms, sem LLM) |
| Hardcoded Rules | Regras com >=78% acurácia derivadas de autopsias, executadas no Rust |
| Session Awareness | Ajuste automático de parâmetros por sessão de mercado e eventos macro |
| Partial Entry | 60% na entrada, 40% no pullback (default para todos os trades) |
| Shadow Paper Trading | Paper trading paralelo ao live para medir slippage real e detectar degradação |
| POC | Point of Control — preço com maior volume negociado (nível institucional) |
| Movement Energy | ATR_rank * volume_ratio. >0.70 = movimento vivo. <0.30 = exaustão |
| Modo Tático | Executor com Hermes offline: scalps conservadores usando /dev/shm |
| Failsafe Mode | Executor sem Hermes >5min: apenas manter posições existentes |
| Regime Guard | Estado macro em /dev/shm para o Executor usar quando Hermes offline |
| RAG Bootstrap | Script que simula 15-30 dias de operacao para pré-popular ChromaDB |
| gRPC | Canal síncrono de baixa latência. Redis = canal assíncrono e persistente |
| Value Area | Faixa de preco com 70% do volume negociado — suporte/resistência institucional |
| Economic Calendar | Calendário de eventos macro que ativa pausas automáticas de trading |
| Conviction Index | Volume_Comprador * Polymarket_Bull_Prob — forca do fluxo direcional |
| MCP (Model Context Protocol) | Protocolo padrão para conectar Hermes a servidores de ferramentas externos |
| PostgreSQL MCP Server | Servidor MCP que permite Hermes consultar o TimescaleDB diretamente via SQL durante o raciocínio |
| Hermes MCP Server | Modo em que o próprio Hermes atua como servidor MCP, expondo Telegram/Discord a ferramentas externas |
| MCP Dynamic Discovery | Hermes detecta mudanças de ferramentas MCP em runtime sem restart |

---

*Hermes Trading System — Manual Completo*
*Nous Research Hermes Agent · Python ML (3 arquivos base adaptados) · Rust Collector · Rust Executor*
*PostgreSQL/TimescaleDB · Redis+AOF · gRPC (tonic) · ChromaDB · Grafana*
*Exchange: Bybit Perpetuals · BTC · ETH · SOL*
*Oráculos: Pyth SDK Rust (primário) · Chainlink alloy-rs (backup) · 12 fontes integradas*
