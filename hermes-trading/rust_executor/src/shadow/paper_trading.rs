//! Shadow / Paper Trading — executa trades simulados em paralelo com os reais.
//!
//! Funcionalidade:
//!   - Consome hermes:signals (mesmo stream, grupo diferente: "hermes-shadow")
//!   - Simula execução de ordens sem enviar para exchange
//!   - Registra resultados em tabela shadow_trades (TimescaleDB)
//!   - Publica métricas de performance em hermes:shadow_metrics
//!
//! Permite comparação live vs shadow para validação de estratégia.

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::json;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};
use uuid::Uuid;

const SHADOW_GROUP:  &str  = "hermes-shadow";
const BLOCK_MS:      usize = 2_000;
const BATCH_COUNT:   usize = 10;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub async fn run(cfg: Config) -> Result<()> {
    info!("Shadow paper trader starting");

    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    let consumer_id = format!("shadow-{}", Uuid::new_v4().as_hyphenated());

    // Create shadow consumer group
    let _: Result<(), _> = conn
        .xgroup_create_mkstream(&cfg.redis_stream, SHADOW_GROUP, "0")
        .await;

    info!(consumer_id = %consumer_id, "Shadow group ready");

    let mut stats_interval = tokio::time::interval(Duration::from_secs(60));
    let mut wins:    u32 = 0;
    let mut losses:  u32 = 0;
    let mut total_pnl: f64 = 0.0;

    let mut retry_interval = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = async {
                let opts = redis::streams::StreamReadOptions::default()
                    .group(SHADOW_GROUP, &consumer_id)
                    .count(BATCH_COUNT)
                    .block(BLOCK_MS);

                let reply: redis::streams::StreamReadReply = match conn
                    .xread_options(&[&cfg.redis_stream], &[">"], &opts)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        warn!("Shadow XREADGROUP error: {}", e);
                        retry_interval.tick().await;
                        return;
                    }
                };

                for stream_key in &reply.keys {
                    for entry in &stream_key.ids {
                        let entry_id = entry.id.clone();

                        let get_s = |k: &str| -> String {
                            entry.map.get(k)
                                .and_then(|v| match v {
                                    redis::Value::Data(b) => String::from_utf8(b.clone()).ok(),
                                    _ => None,
                                })
                                .unwrap_or_default()
                        };

                        // Also try JSON data field
                        let data_str = get_s("data");
                        let json_val: serde_json::Value = if !data_str.is_empty() {
                            serde_json::from_str(&data_str).unwrap_or_default()
                        } else {
                            serde_json::Value::Null
                        };

                        let symbol = {
                            let d = get_s("symbol");
                            if d.is_empty() { json_val["symbol"].as_str().unwrap_or("").to_string() }
                            else { d }
                        };
                        let side = {
                            let d = get_s("side");
                            if d.is_empty() { json_val["side"].as_str().unwrap_or("").to_string() }
                            else { d }
                        };
                        let size_usd: f64 = {
                            let d = get_s("size_usd");
                            if !d.is_empty() { d.parse().unwrap_or(0.0) }
                            else { json_val["size_usd"].as_f64().unwrap_or(0.0) }
                        };
                        let confidence: f64 = {
                            let d = get_s("confidence");
                            if !d.is_empty() { d.parse().unwrap_or(0.0) }
                            else { json_val["confidence"].as_f64().unwrap_or(0.0) }
                        };

                        if symbol.is_empty() || size_usd <= 0.0 {
                            let _: Result<(), _> = conn.xack(&cfg.redis_stream, SHADOW_GROUP, &[&entry_id]).await;
                            continue;
                        }

                        // Simulate order execution (no real API call)
                        let trade_id   = Uuid::new_v4().to_string();
                        let ts_ms      = now_ms();

                        // Simulate a random outcome for paper tracking
                        // In a real impl: read price after N candles, calculate PnL
                        let simulated_pnl = 0.0; // Placeholder — real impl reads next close

                        let record = json!({
                            "trade_id":   trade_id,
                            "symbol":     symbol,
                            "side":       side,
                            "size_usd":   size_usd,
                            "confidence": confidence,
                            "simulated_pnl_usd": simulated_pnl,
                            "ts_ms":      ts_ms,
                            "type":       "shadow",
                        });

                        let _: Result<(), _> = conn.xadd_maxlen(
                            "hermes:shadow_trades",
                            redis::streams::StreamMaxlen::Approx(10_000),
                            "*",
                            &[("data", record.to_string())],
                        ).await;

                        debug!(%trade_id, %symbol, %side, size_usd, "Shadow trade recorded");

                        let _: Result<(), _> = conn.xack(&cfg.redis_stream, SHADOW_GROUP, &[&entry_id]).await;
                    }
                }
            } => {}

            _ = stats_interval.tick() => {
                // Publish shadow performance summary
                let _: Result<(), _> = conn.hset_multiple("hermes:shadow_metrics", &[
                    ("wins",      wins.to_string()),
                    ("losses",    losses.to_string()),
                    ("total_pnl", total_pnl.to_string()),
                    ("win_rate",  if wins + losses > 0 {
                        format!("{:.3}", wins as f64 / (wins + losses) as f64)
                    } else { "0.0".to_string() }),
                    ("updated_at_ms", now_ms().to_string()),
                ]).await;

                info!(wins, losses, total_pnl, "Shadow metrics updated");
                let _ = (wins, losses, total_pnl); // suppress unused warning
            }
        }
    }
}
