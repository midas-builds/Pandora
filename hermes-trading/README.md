# 🪁 HERMES TRADING SYSTEM

> Autonomous crypto trading system with Rust data infrastructure, Python ML ensemble,
> and Nous Research Hermes LLM orchestration.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    HERMES TRADING SYSTEM                     │
│                                                             │
│  ┌──────────────────┐      gRPC       ┌─────────────────┐  │
│  │  rust_collector  │ ─────────────→  │    ml_engine    │  │
│  │  (systemd)       │                 │    (Docker)     │  │
│  │                  │                 │                 │  │
│  │ • Binance WS     │                 │ • TimeSeal      │  │
│  │ • Bybit WS       │                 │ • 100+ features │  │
│  │ • 9 Oracles      │                 │ • LGB+XGB+RF    │  │
│  │ • Microstructure │                 │ • FastAPI       │  │
│  │ • TimescaleDB    │                 └────────┬────────┘  │
│  └──────────────────┘                          │ HTTP      │
│                                                ↓           │
│  ┌──────────────────────────────────────────────────────┐  │
│  │              hermes_orchestrator (Docker)            │  │
│  │                                                      │  │
│  │  Hermes Agent → 3 Sub-agents → RAG → LLM decision   │  │
│  │  Hardcoded Rules → Loss Autopsy → Signal publish     │  │
│  └──────────────────────────┬───────────────────────────┘  │
│                              │ Redis + gRPC                 │
│                              ↓                              │
│  ┌──────────────────┐                                       │
│  │  rust_executor   │                                       │
│  │  (systemd)       │                                       │
│  │                  │                                       │
│  │ • 15 validations │                                       │
│  │ • Partial entry  │                                       │
│  │ • Trailing stop  │                                       │
│  │ • TACTICAL mode  │                                       │
│  │ • Shadow trading │                                       │
│  └──────────────────┘                                       │
└─────────────────────────────────────────────────────────────┘
```

## Components (4)

| Component | Language | Runtime | Purpose |
|-----------|----------|---------|---------|
| `rust_collector` | Rust | systemd | Data ingestion — exchanges + 9 oracles |
| `rust_executor` | Rust | systemd | Order execution with 15-step validation |
| `ml_engine` | Python | Docker | ML inference — LightGBM + XGBoost + RF |
| `hermes_orchestrator` | Python | Docker | LLM agent — Nous Research Hermes |

## Docker Services (7)

| Service | Image | Port |
|---------|-------|------|
| timescaledb | timescale/timescaledb:latest-pg15 | 5432 |
| redis | redis:7-alpine | 6379 |
| chromadb | chromadb/chroma | 8001 |
| ml_engine | ./ml_engine | 8000 |
| hermes_orchestrator | ./hermes_orchestrator | — |
| grafana | grafana/grafana | 3000 |
| prometheus | prom/prometheus | 9090 |

## Quick Start

### Prerequisites

- Rust 1.78+ (`curl https://sh.rustup.rs | sh`)
- Python 3.12+
- Docker + Docker Compose
- TimescaleDB (via Docker)
- Redis (via Docker)

### 1. Configure environment

```bash
cp .env.example .env
# Edit .env with your API keys and secrets
```

### 2. Full deploy

```bash
bash scripts/deploy.sh
```

### 3. Verify

```bash
bash scripts/health_check.sh
```

### 4. View dashboards

Open http://localhost:3000 (Grafana)
Default login: `admin` / `hermes_admin_change_me`

---

## Validation Pipeline (15 checks)

| # | Check | Fail action |
|---|-------|-------------|
| 1 | Safety state ≠ PANIC/FAILSAFE | Block |
| 2 | Heartbeat: Hermes last seen < timeout | Block |
| 3 | Oracle sanity (Pyth + Chainlink) | Block |
| 4 | Spread anomaly < 0.3% | Block |
| 5 | Session check (no DEAD zone) | Block |
| 6 | Economic calendar (no event < 2h) | Block |
| 7 | Funding check (not < 30min reset) | Block |
| 8 | Regime guardrail (no CRISIS) | Block |
| 9 | Hardcoded rules | Block / Reduce |
| 10 | Exposure check (corr-adjusted) | Block |
| 11 | Max open positions | Block |
| 12 | Position size ≤ limit | Block |
| 13 | Daily loss < limit | Block |
| 14 | Drawdown < limit | Block |
| 15 | ML signal freshness < 60s | Block |

## Safety States

```
NORMAL ──→ TACTICAL  (Hermes heartbeat lost > timeout)
NORMAL ──→ FAILSAFE  (Validation hard-fail)
ANY    ──→ PANIC     (Daily loss / max drawdown breached)
```

## Oracle Sources

| Oracle | Interval | SDK/API |
|--------|----------|---------|
| Pyth Network | 3s | pyth-sdk |
| Chainlink | 30s | alloy-rs on-chain |
| Deribit (P/C, IV, max pain) | 5min | REST API v2 |
| Coinglass (funding + L/S) | 5min | REST API |
| Fear & Greed | 1h | alternative.me |
| Macro (DXY/SPY/VIX/Gold) | 1h | Yahoo + Glassnode + CryptoQuant |
| ETF Flows (IBIT+FBTC) | 4h | Alpha Vantage |
| Whale Alert | 15min | whale-alert.io |
| News | 15min | CryptoPanic + CoinDesk RSS + Reddit |

## Microstructure Metrics

- **VPIN** — Volume-synchronized Probability of Informed Trading
- **Aggressor Ratio** — Buy/(Buy+Sell) rolling 30s
- **Book Delta Velocity** — Rate of change in bid/ask imbalance
- **Absorption Score** — Large orders absorbed without price movement

## Logs

```bash
# Systemd services
journalctl -u hermes-collector -f
journalctl -u hermes-executor  -f

# Docker services
docker compose logs -f ml_engine
docker compose logs -f hermes_orchestrator
```

---

*Hermes Trading System — built for autonomous, risk-managed crypto trading.*
