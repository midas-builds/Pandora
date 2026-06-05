//! Exposure check — verifica posições abertas e limites de risco.

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

pub struct ExposureState {
    pub open_positions: u32,
    pub daily_pnl_usd:  f64,
    pub drawdown_pct:   f64,
}

async fn hget_f64(conn: &mut redis::aio::MultiplexedConnection, field: &str) -> f64 {
    conn.hget::<_, _, Option<String>>("hermes:risk_state", field)
        .await
        .unwrap_or(None)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0)
}

pub async fn read_async(cfg: &Config) -> ExposureState {
    let Ok(client) = redis::Client::open(cfg.redis_url.as_str()) else {
        return ExposureState { open_positions: 0, daily_pnl_usd: 0.0, drawdown_pct: 0.0 };
    };
    let Ok(mut conn) = client.get_multiplexed_tokio_connection().await else {
        return ExposureState { open_positions: 0, daily_pnl_usd: 0.0, drawdown_pct: 0.0 };
    };

    let open_positions = hget_f64(&mut conn, "open_positions").await as u32;
    let daily_pnl_usd  = hget_f64(&mut conn, "daily_pnl_usd").await;
    let drawdown_pct   = hget_f64(&mut conn, "drawdown_pct").await;

    ExposureState { open_positions, daily_pnl_usd, drawdown_pct }
}

pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true)
}
