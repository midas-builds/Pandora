//! Redis Signal Receiver — consome hermes:signals stream via Consumer Group.
//!
//! Protocolo:
//!   XREADGROUP GROUP hermes-executor {consumer_id} COUNT 10 BLOCK 2000 STREAMS hermes:signals >
//!   XACK hermes:signals hermes-executor {id}  (após processar com sucesso)
//!
//! Campos do sinal (campo "data" JSON ou campos diretos):
//!   symbol        — "BTCUSDT" | "ETHUSDT" | "SOLUSDT"
//!   side          — "BUY" | "SELL"
//!   size_usd      — tamanho em USD
//!   confidence    — [0, 1]
//!   ml_age_ms     — idade do sinal em ms
//!   ts_ms         — timestamp de geração
//!
//! Descarta sinais com idade > 60_000ms.

use crate::config::Config;
use crate::order::manager::TradeSignal;
use anyhow::Result;
use redis::AsyncCommands;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use uuid::Uuid;

const SIGNAL_MAX_AGE_MS: i64 = 60_000;
const BLOCK_MS:          usize = 2_000;
const BATCH_COUNT:       usize = 10;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn extract_str(entry: &redis::streams::StreamId, key: &str) -> String {
    entry.map.get(key)
        .and_then(|v| match v {
            redis::Value::Data(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        })
        .unwrap_or_default()
}

pub async fn run(cfg: Config, tx: mpsc::Sender<TradeSignal>) -> Result<()> {
    info!("Signal receiver starting — stream={}", cfg.redis_stream);

    let consumer_id = format!("executor-{}", Uuid::new_v4().as_hyphenated());

    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    // Create consumer group (ignore BUSYGROUP error if already exists)
    let _: Result<(), _> = conn
        .xgroup_create_mkstream(&cfg.redis_stream, &cfg.redis_group, "$")
        .await;

    info!(consumer_id = %consumer_id, group = %cfg.redis_group, "Consumer group ready");

    let mut retry_interval = tokio::time::interval(Duration::from_secs(1));

    loop {
        let opts = redis::streams::StreamReadOptions::default()
            .group(&cfg.redis_group, &consumer_id)
            .count(BATCH_COUNT)
            .block(BLOCK_MS);

        let reply: redis::streams::StreamReadReply = match conn
            .xread_options(&[&cfg.redis_stream], &[">"], &opts)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("XREADGROUP error: {} — retrying in 1s", e);
                retry_interval.tick().await;
                continue;
            }
        };

        for stream_key in &reply.keys {
            for entry in &stream_key.ids {
                let entry_id = entry.id.clone();

                // Parse signal fields — try direct fields first, then "data" JSON
                let data_str = extract_str(entry, "data");
                let json_val: serde_json::Value = if !data_str.is_empty() {
                    serde_json::from_str(&data_str).unwrap_or_default()
                } else {
                    serde_json::Value::Null
                };

                let get_s = |k: &str| -> String {
                    let direct = extract_str(entry, k);
                    if !direct.is_empty() { direct }
                    else { json_val[k].as_str().unwrap_or("").to_string() }
                };
                let get_f = |k: &str, d: f64| -> f64 {
                    let s = get_s(k);
                    if !s.is_empty() { s.parse().unwrap_or(d) }
                    else { json_val[k].as_f64().unwrap_or(d) }
                };
                let get_i = |k: &str| -> i64 {
                    let s = get_s(k);
                    if !s.is_empty() { s.parse().unwrap_or(0) }
                    else { json_val[k].as_i64().unwrap_or(0) }
                };

                let symbol     = get_s("symbol");
                let side       = get_s("side");
                let size_usd   = get_f("size_usd", 0.0);
                let confidence = get_f("confidence", 0.0);
                let ts_ms      = get_i("ts_ms");
                let ml_age_ms  = get_i("ml_age_ms");

                // Validate required fields
                if symbol.is_empty() || (side != "BUY" && side != "SELL") || size_usd <= 0.0 {
                    warn!(%entry_id, %symbol, %side, size_usd, "Invalid signal — discarding");
                    ack(&mut conn, &cfg.redis_stream, &cfg.redis_group, &entry_id).await;
                    continue;
                }

                // Age check
                let age_ms = if ml_age_ms > 0 { ml_age_ms }
                    else if ts_ms > 0 { now_ms() - ts_ms }
                    else { 0 };

                if age_ms > SIGNAL_MAX_AGE_MS {
                    warn!(%entry_id, age_ms, "Signal too old (>{}ms) — discarding", SIGNAL_MAX_AGE_MS);
                    ack(&mut conn, &cfg.redis_stream, &cfg.redis_group, &entry_id).await;
                    continue;
                }

                debug!(%entry_id, %symbol, %side, size_usd, confidence, age_ms, "Signal received");

                let signal = TradeSignal {
                    symbol,
                    side,
                    size_usd,
                    confidence,
                    ml_signal_age_ms: age_ms,
                    entry_id: entry_id.clone(),
                };

                if tx.send(signal).await.is_err() {
                    warn!("Order manager channel closed — stopping signal receiver");
                    return Ok(());
                }

                // ACK after successful channel send.
                // NOTE: This provides at-most-once delivery. If the process crashes
                // between channel send and order manager processing, the signal is lost.
                // For at-least-once delivery, we would need the order manager to ACK
                // after processing, but that requires a request-response architecture.
                // The current design is acceptable for trading signals since duplicate
                // execution would be worse than missing a signal.
                ack(&mut conn, &cfg.redis_stream, &cfg.redis_group, &entry_id).await;
            }
        }
    }
}

async fn ack(
    conn:   &mut redis::aio::MultiplexedConnection,
    stream: &str,
    group:  &str,
    id:     &str,
) {
    let _: Result<(), _> = conn.xack(stream, group, &[id]).await;
}
