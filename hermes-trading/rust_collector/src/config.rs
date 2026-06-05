//! Runtime configuration — loaded from config.toml, overridable by env vars.

use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::Path;
use std::collections::HashMap;

#[derive(Clone, Debug, Deserialize)]
pub struct GeneralConfig {
    pub redis_url: String,
    pub db_url: String,
    pub symbols: Vec<String>,
    pub grpc_port: u16,
}

#[derive(Clone, Debug, Deserialize)]
pub struct WebsocketConfig {
    pub binance_ws: String,
    pub bybit_ws: String,
    pub reconnect_delay_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct VpinConfig {
    pub bucket_size_usd: f64,
    pub window_buckets: u32,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Thresholds {
    pub chainlink_block_pct: f64,
    pub chainlink_alert_pct: f64,
    pub pyth_confidence_alert: f64,
    pub conflict_high: f64,
    pub funding_extreme: f64,
    pub funding_pause_minutes: u64,
    pub whale_min_usd: f64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct HeartbeatConfig {
    pub interval_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AppConfig {
    pub general: GeneralConfig,
    pub websocket: WebsocketConfig,
    pub pyth_feeds: Option<HashMap<String, String>>,
    pub chainlink_feeds: Option<HashMap<String, String>>,
    pub vpin: Option<HashMap<String, VpinConfig>>,
    pub thresholds: Option<Thresholds>,
    pub heartbeat: Option<HeartbeatConfig>,
}

impl AppConfig {
    /// Load from config.toml file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let content = std::fs::read_to_string(path.as_ref())
            .context("Failed to read config.toml")?;
        let config: AppConfig = toml::from_str(&content)
            .context("Failed to parse config.toml")?;
        Ok(config)
    }

    /// Load defaults merging CLI path or default location.
    pub fn load() -> Result<Self> {
        let path = std::env::var("CONFIG_PATH")
            .unwrap_or_else(|_| "config.toml".to_string());
        Self::from_file(&path)
    }

    /// Get VPIN config for a symbol, or default.
    pub fn vpin_for_symbol(&self, symbol: &str) -> VpinConfig {
        self.vpin
            .as_ref()
            .and_then(|m| m.get(symbol))
            .cloned()
            .unwrap_or(VpinConfig {
                bucket_size_usd: 50000.0,
                window_buckets: 50,
            })
    }
}
