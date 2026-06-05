# Arquitetura do Hermes Trading System

## Visão Geral
O sistema é dividido em quatro componentes principais que se comunicam via gRPC e Redis.

### 1. Rust Collector (`rust_collector`)
- **Papel**: Ingestão de dados de alta performance.
- **Entradas**: Binance WS (Preço/Book), Bybit WS (Funding/OI), Oráculos (Pyth, Chainlink, Deribit, etc).
- **Saídas**: TimescaleDB (persistência) e gRPC stream (para ML Engine).
- **Runtime**: systemd (nativo).

### 2. ML Engine (`ml_engine`)
- **Papel**: Processamento estatístico e inteligência preditiva.
- **Processamento**: Transforma o `CollectorSnapshot` em um `TimeSeal` (90+ campos).
- **Modelos**: Ensemble de LightGBM, XGBoost e Random Forest.
- **Saídas**: FastAPI (sinais e probabilidades bullish).
- **Runtime**: Docker.

### 3. Hermes Orchestrator (`hermes_orchestrator`)
- **Papel**: Raciocínio qualitativo e tomada de decisão final.
- **Processo**:
    - Consulta Sub-agentes (Técnico, Sentimento, Macro).
    - Dual RAG (Memória histórica e Diário de trades).
    - Validação em Motor de Regras (Hardcoded).
    - Execução via LLM (Hermes-3).
- **Saídas**: Redis (barramento de sinais) e gRPC para o Executor.
- **Runtime**: Docker.

### 4. Rust Executor (`rust_executor`)
- **Papel**: Execução segura e gerenciamento de ordens.
- **Pipeline**: 15 validações sequenciais (Safety State, Oracle Check, Session, etc).
- **Modos**: Normal, Tactical (autônomo se o Orchestrator cair), Failsafe e Panic.
- **Runtime**: systemd (nativo).

## Fluxo de Sinais
1. `Collector` → `ML Engine` (via gRPC)
2. `ML Engine` → `Orchestrator` (via API HTTP)
3. `Orchestrator` → `Executor` (via Redis / gRPC)
4. `Executor` → `Exchange` (via REST API)
