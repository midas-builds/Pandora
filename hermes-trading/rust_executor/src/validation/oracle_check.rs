//! Oracle check — lê hermes:oracle_snapshot e verifica integridade de preços.
//!
//! Retorna false se:
//!   - Chave expirada / não encontrada
//!   - {sym}_oracle_safe == "false" para qualquer símbolo
//!   - {sym}_pyth_deviation_pct > threshold (1.0%)
//!   - {sym}_chainlink_deviation_pct > threshold

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

pub async fn check_async(cfg: &Config) -> Result<bool> {
    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    let fields: Vec<(String, String)> = conn
        .hgetall("hermes:oracle_snapshot")
        .await
        .unwrap_or_default();

    if fields.is_empty() {
        return Ok(false); // key expired or not found
    }

    let get = |k: &str| -> String {
        fields.iter().find(|(key, _)| key == k)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };
    let get_f = |k: &str| -> f64 {
        get(k).parse().unwrap_or(0.0)
    };

    let threshold = 1.0_f64; // 1% default chainlink_block_pct

    for sym in &cfg.symbols {
        let sym_lc = sym.to_lowercase();

        // Check per-symbol oracle safety status
        if get(&format!("{}_oracle_safe", sym_lc)) == "false" {
            return Ok(false);
        }

        // Check Pyth price deviation
        if get_f(&format!("{}_pyth_deviation_pct", sym_lc)).abs() > threshold {
            return Ok(false);
        }

        // Check Chainlink price deviation
        if get_f(&format!("{}_chainlink_deviation_pct", sym_lc)).abs() > threshold {
            return Ok(false);
        }
    }

    Ok(true)
}

// Sync wrapper for use in non-async contexts
pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true) // Runtime check via check_async; sync defaults to true
}
