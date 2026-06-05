//! Executor runtime configuration.

use anyhow::Result;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
pub struct Config {
    // ── Exchange credentials ─────────────────────────────────────────────────
    pub binance_api_key:    String,
    pub binance_api_secret: String,
    pub bybit_api_key:      String,
    pub bybit_api_secret:   String,

    // ── gRPC / Redis ─────────────────────────────────────────────────────────
    pub hermes_grpc_addr: String,       // Hermes Orchestrator gRPC address
    pub redis_url:        String,
    pub redis_group:      String,       // default "hermes-executor"
    pub redis_stream:     String,       // default "hermes:signals"

    // ── Shared memory ────────────────────────────────────────────────────────
    pub shm_path: String,               // default "/dev/shm/hermes/hermes_state.json"

    // ── Risk limits ──────────────────────────────────────────────────────────
    pub max_position_usd:      f64,
    pub max_daily_loss_usd:    f64,
    pub max_drawdown_pct:      f64,
    pub max_open_positions:    u32,
    pub heartbeat_timeout_s:   u64,     // TACTICAL mode trigger

    // ── Symbols ──────────────────────────────────────────────────────────────
    pub symbols: Vec<String>,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        Ok(envy::from_env::<Config>()?)
    }
}
