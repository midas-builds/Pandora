//! Conflict Score — |ML_signal - Flow_signal|
//!
//! Fórmula do blueprint:
//!   technical_signal = ml_direction * ml_confidence
//!   flow_signal      = (buy_vol / total_vol) * (2 * poly_bull_prob - 1)
//!   conflict_score   = |technical_signal - flow_signal|   ∈ [0, 1]
//!
//! Onde:
//!   ml_direction  = +1 (BUY) | -1 (SELL) | 0 (NEUTRAL)
//!   ml_confidence ∈ [0, 1]   (do hermes:ml_signals:{sym})
//!   buy_vol/total = buy_sell_aggressor_ratio (de hermes:microstructure:{sym})
//!   poly_bull_prob = 0.5 por padrão (Polymarket; campo futuro)
//!
//! Loop: a cada 5s lê Redis, calcula e publica conflict_score em:
//!   hermes:microstructure:{sym}  (campo "conflict_score")
//!   hermes:oracle_snapshot       (campo "{sym}_conflict_score")

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info};

const PUBLISH_INTERVAL_S: u64 = 5;
const REDIS_TTL:          i64 = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Core calculation (also exported for use by other modules)
// ─────────────────────────────────────────────────────────────────────────────

/// Compute conflict score as defined in the blueprint.
pub fn compute(
    ml_direction:    f64,   // +1.0 | -1.0 | 0.0
    ml_confidence:   f64,   // [0, 1]
    volume_buy:      f64,   // buy volume
    volume_total:    f64,   // total volume
    poly_bull_prob:  f64,   // [0, 1]  (default 0.5)
) -> f64 {
    let technical_signal = ml_direction * ml_confidence;
    let buy_ratio  = if volume_total > 0.0 { volume_buy / volume_total } else { 0.5 };
    let flow_signal = buy_ratio * (2.0 * poly_bull_prob - 1.0);
    (technical_signal - flow_signal).abs().min(1.0)
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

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
) -> f64 {
    conn.hget::<_, _, Option<String>>(key, field)
        .await
        .ok()
        .flatten()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0)
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, mut _rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("conflict_score starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let symbols  = cfg.general.symbols.clone();

    let mut interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        interval.tick().await;
        let ts_ms = now_ms();

        for sym in &symbols {
            let sym_lc  = sym.to_lowercase();
            let micro_key  = format!("hermes:microstructure:{}", sym_lc);
            let signal_key = format!("hermes:ml_signals:{}", sym_lc);

            // Read inputs
            let aggressor_ratio = read_f64(&mut conn, &micro_key, "buy_sell_aggressor_ratio").await;

            // ML signal fields (may not exist yet — graceful default)
            let direction_str: String = conn
                .hget::<_, _, Option<String>>(&signal_key, "side")
                .await.ok().flatten().unwrap_or_else(|| "NEUTRAL".into());
            let ml_conf = read_f64(&mut conn, &signal_key, "confidence").await;
            let poly    = read_f64(&mut conn, &signal_key, "polymarket_bull_prob").await;

            let ml_dir = match direction_str.as_str() {
                "BUY"  =>  1.0_f64,
                "SELL" => -1.0_f64,
                _      =>  0.0_f64,
            };
            // aggressor_ratio IS buy_vol / total_vol
            let poly_bull = if poly == 0.0 { 0.5 } else { poly };

            let score = compute(ml_dir, ml_conf, aggressor_ratio, 1.0, poly_bull);

            // Publish to microstructure hash
            let _: Result<(), _> = conn.hset_multiple(&micro_key, &[
                ("conflict_score",          score.to_string()),
                ("conflict_score_updated",  ts_ms.to_string()),
            ]).await;
            let _: Result<i64, _> = conn.expire::<_, i64>(&micro_key, REDIS_TTL).await;

            // Also merge into oracle_snapshot for the Executor
            let _: Result<(), _> = conn.hset_multiple("hermes:oracle_snapshot", &[
                (format!("{}_conflict_score", sym_lc), score.to_string()),
            ]).await;

            debug!(symbol = %sym, conflict_score = score, "Conflict score published");
        }
    }
}
