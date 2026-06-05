//! Conviction Index — Vol_buy × Poly_bull
//!
//! conviction_index = buy_sell_aggressor_ratio * polymarket_bull_prob
//!   ∈ [0, 1]  onde:
//!   0.0 = sem convicção (aggressor fraco OU Polymarket bearish)
//!   1.0 = convicção máxima (aggressor 100% buy E Polymarket 100% bull)
//!
//! Publica em hermes:microstructure:{sym} a cada 5s.

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info};

const PUBLISH_INTERVAL_S: u64 = 5;
const REDIS_TTL:          i64 = 10;

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))
}

async fn read_f64(
    conn: &mut redis::aio::MultiplexedConnection,
    key: &str,
    field: &str,
    default: f64,
) -> f64 {
    conn.hget::<_, _, Option<String>>(key, field)
        .await.ok().flatten()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

pub async fn run(cfg: AppConfig, mut _rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("conviction_index starting");

    let mut conn    = get_redis(&cfg.general.redis_url).await?;
    let symbols     = cfg.general.symbols.clone();
    let mut interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        interval.tick().await;
        let ts_ms = now_ms();

        for sym in &symbols {
            let sym_lc    = sym.to_lowercase();
            let micro_key = format!("hermes:microstructure:{}", sym_lc);
            let sig_key   = format!("hermes:ml_signals:{}", sym_lc);

            let aggressor  = read_f64(&mut conn, &micro_key, "buy_sell_aggressor_ratio", 0.5).await;
            let poly_bull  = {
                let v = read_f64(&mut conn, &sig_key, "polymarket_bull_prob", 0.0).await;
                if v == 0.0 { 0.5 } else { v }
            };

            let conviction = aggressor * poly_bull;

            let _: Result<(), _> = conn.hset_multiple(&micro_key, &[
                ("conviction_index",         conviction.to_string()),
                ("conviction_index_updated", ts_ms.to_string()),
            ]).await;
            let _: Result<i64, _> = conn.expire::<_, i64>(&micro_key, REDIS_TTL).await;

            debug!(symbol = %sym, conviction, "Conviction index published");
        }
    }
}
