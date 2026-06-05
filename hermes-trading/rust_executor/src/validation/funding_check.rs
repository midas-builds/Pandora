//! Funding check — verifica se funding reset está iminente.
//!
//! Bloqueia se: rate > 0.04% E reset_min <= 30
//! Lê hermes:funding_timing (campo btcusdt_rate, btcusdt_reset_min)

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

pub async fn check_async(cfg: &Config, symbol: &str) -> bool {
    let Ok(client) = redis::Client::open(cfg.redis_url.as_str()) else { return true };
    let Ok(mut conn) = client.get_multiplexed_tokio_connection().await else { return true };

    let prefix = symbol.to_lowercase().replace("usdt", "usdt"); // e.g. "btcusdt"
    let rate_str: Option<String> = conn
        .hget("hermes:funding_timing", format!("{}_rate", prefix))
        .await.unwrap_or(None);
    let mins_str: Option<String> = conn
        .hget("hermes:funding_timing", format!("{}_reset_min", prefix))
        .await.unwrap_or(None);

    let rate: f64 = rate_str.and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let mins: i64 = mins_str.and_then(|s| s.parse().ok()).unwrap_or(999);

    !(rate.abs() > 0.04 && mins <= 30)
}

pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true) // Full check done async in order manager
}
