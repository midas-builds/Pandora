//! Fear & Greed Oracle — standalone loop 1h.
//!
//! Fonte: https://api.alternative.me/fng/?limit=2
//! Publica em hermes:macro (merge) com TTL 65min.
//! O macro_data.rs também lê F&G — este módulo garante atualização
//! independente mesmo que macro_data falhe.

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{error, info, warn};

const LOOP_INTERVAL_S: u64 = 3600;
const REDIS_TTL:       i64 = 3900;

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await.context("Redis")
}

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_fear_greed starting — loop {}s", LOOP_INTERVAL_S);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        match crate::oracles::macro_data::fetch_fear_greed(&http).await {
            Ok((value, label, delta)) => {
                let ts_ms = now_ms();
                let key = "hermes:macro";

                let _: Result<(), _> = conn.hset_multiple(key, &[
                    ("fear_greed_index",     value.to_string()),
                    ("fear_greed_label",     label.clone()),
                    ("fear_greed_delta_24h", delta.to_string()),
                    ("fg_updated_at_ms",     ts_ms.to_string()),
                ]).await;
                let _: Result<i64, _> = conn.expire::<_, i64>(key, REDIS_TTL).await;

                let event = json!({
                    "event_type":       "fear_greed_update",
                    "fear_greed_index": value,
                    "fear_greed_label": label,
                    "fear_greed_delta": delta,
                });
                let _ = tx.send(event);
                info!(value, label, delta, "Fear & Greed updated");
            }
            Err(e) => error!(error = %e, "Fear & Greed fetch failed"),
        }
    }
}
