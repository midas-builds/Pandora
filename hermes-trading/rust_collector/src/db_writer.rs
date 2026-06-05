//! DB Writer — persiste eventos do broadcast para TimescaleDB.
//!
//! Eventos consumidos (do broadcast channel):
//!   "agg_trade"    → tabela trades (hypertable)
//!   "new_candle"   → tabela ohlcv  (hypertable)
//!   "microstructure_snapshot" → tabela microstructure_history (hypertable)
//!
//! Usa deadpool-postgres com pool de conexões.
//! Falhas de DB são logadas mas NÃO param o loop (degraded mode).
//!
//! Batch insert: acumula até BATCH_SIZE eventos ou FLUSH_MS ms, o que vier primeiro.

use crate::config::AppConfig as Config;
use anyhow::Result;
use deadpool_postgres::{Config as PgConfig, Runtime};
use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

const BATCH_SIZE: usize = 50;
const FLUSH_MS:   u64   = 5_000;

// ─────────────────────────────────────────────────────────────────────────────
// Pool helpers
// ─────────────────────────────────────────────────────────────────────────────

async fn build_pool(db_url: &str) -> Result<deadpool_postgres::Pool> {
    let mut cfg = PgConfig::new();
    cfg.url = Some(db_url.to_string());
    let pool = cfg
        .create_pool(Some(Runtime::Tokio1), tokio_postgres::NoTls)
        .map_err(|e| anyhow::anyhow!("DB pool creation failed: {}", e))?;
    Ok(pool)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// ─────────────────────────────────────────────────────────────────────────────
// Insert helpers
// ─────────────────────────────────────────────────────────────────────────────

async fn insert_trade(
    client: &tokio_postgres::Client,
    v: &Value,
) -> std::result::Result<(), tokio_postgres::Error> {
    let sym   = v["symbol"].as_str().unwrap_or("UNKNOWN");
    let price = v["price"].as_f64().unwrap_or(0.0);
    let qty   = v["qty_usd"].as_f64().unwrap_or(0.0);
    let buyer = v["is_buyer_maker"].as_bool().unwrap_or(false);
    let ts_ms = v["ts_ms"].as_i64().unwrap_or_else(now_ms);

    client.execute(
        "INSERT INTO trades (time, symbol, price, qty_usd, is_buyer_maker) \
         VALUES (to_timestamp($1::bigint / 1000.0), $2, $3, $4, $5) \
         ON CONFLICT DO NOTHING",
        &[&ts_ms, &sym, &price, &qty, &buyer],
    ).await?;
    Ok(())
}

async fn insert_candle(
    client: &tokio_postgres::Client,
    v: &Value,
) -> std::result::Result<(), tokio_postgres::Error> {
    let sym  = v["symbol"].as_str().unwrap_or("UNKNOWN");
    let tf   = v["timeframe"].as_str().unwrap_or("1m");
    let o    = v["open"].as_f64().unwrap_or(0.0);
    let h    = v["high"].as_f64().unwrap_or(0.0);
    let l    = v["low"].as_f64().unwrap_or(0.0);
    let c    = v["close"].as_f64().unwrap_or(0.0);
    let vol  = v["volume"].as_f64().unwrap_or(0.0);
    let ts_ms = v["ts_ms"].as_i64().unwrap_or_else(now_ms);

    client.execute(
        "INSERT INTO ohlcv (time, symbol, timeframe, open, high, low, close, volume) \
         VALUES (to_timestamp($1::bigint / 1000.0), $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT DO NOTHING",
        &[&ts_ms, &sym, &tf, &o, &h, &l, &c, &vol],
    ).await?;
    Ok(())
}

async fn insert_microstructure(
    client: &tokio_postgres::Client,
    v: &Value,
) -> std::result::Result<(), tokio_postgres::Error> {
    let sym    = v["symbol"].as_str().unwrap_or("UNKNOWN");
    let vpin   = v["vpin"].as_f64().unwrap_or(0.5);
    let aggr   = v["buy_sell_aggressor_ratio"].as_f64().unwrap_or(0.5);
    let bkdv   = v["book_delta_velocity"].as_f64().unwrap_or(0.0);
    let abs_s  = v["absorption_score"].as_f64().unwrap_or(0.0);
    let mslope = v["micro_slope"].as_f64().unwrap_or(0.0);
    let energy = v["movement_energy"].as_f64().unwrap_or(0.5);
    let sess   = v["session_state"].as_str().unwrap_or("unknown");
    let ts_ms  = v["updated_at_ms"].as_i64().unwrap_or_else(now_ms);

    client.execute(
        "INSERT INTO microstructure_history \
         (time, symbol, vpin, buy_sell_aggressor_ratio, book_delta_velocity, \
          absorption_score, micro_slope, movement_energy, session_state) \
         VALUES (to_timestamp($1::bigint / 1000.0), $2, $3, $4, $5, $6, $7, $8, $9) \
         ON CONFLICT DO NOTHING",
        &[&ts_ms, &sym, &vpin, &aggr, &bkdv, &abs_s, &mslope, &energy, &sess],
    ).await?;
    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: Config, mut rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("db_writer starting");

    // Try to build DB pool — if DB is unavailable, run in degraded mode (log only)
    let pool = match build_pool(&cfg.general.db_url).await {
        Ok(p) => {
            info!("db_writer: TimescaleDB pool created");
            Some(p)
        }
        Err(e) => {
            warn!("db_writer: DB unavailable ({}), running in degraded mode", e);
            None
        }
    };

    let mut flush_interval = tokio::time::interval(Duration::from_millis(FLUSH_MS));
    let mut trade_batch:  Vec<Value> = Vec::with_capacity(BATCH_SIZE);
    let mut candle_batch: Vec<Value> = Vec::with_capacity(BATCH_SIZE);
    let mut micro_batch:  Vec<Value> = Vec::with_capacity(BATCH_SIZE);

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        let etype = val.get("event_type").and_then(Value::as_str).unwrap_or("");
                        match etype {
                            "agg_trade"  => {
                                trade_batch.push(val);
                                if trade_batch.len() >= BATCH_SIZE {
                                    flush_trades(&pool, &mut trade_batch).await;
                                }
                            }
                            "new_candle" => {
                                candle_batch.push(val);
                                if candle_batch.len() >= BATCH_SIZE {
                                    flush_candles(&pool, &mut candle_batch).await;
                                }
                            }
                            "microstructure_snapshot" => {
                                micro_batch.push(val);
                                if micro_batch.len() >= BATCH_SIZE {
                                    flush_micro(&pool, &mut micro_batch).await;
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("db_writer lagged by {} messages", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        warn!("db_writer broadcast channel closed");
                        break;
                    }
                }
            }

            _ = flush_interval.tick() => {
                // Time-based flush — ensures data is written even during low volume
                if !trade_batch.is_empty()  { flush_trades(&pool, &mut trade_batch).await; }
                if !candle_batch.is_empty() { flush_candles(&pool, &mut candle_batch).await; }
                if !micro_batch.is_empty()  { flush_micro(&pool, &mut micro_batch).await; }
            }
        }
    }

    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// Flush helpers
// ─────────────────────────────────────────────────────────────────────────────

async fn flush_trades(pool: &Option<deadpool_postgres::Pool>, batch: &mut Vec<Value>) {
    if batch.is_empty() { return; }
    let rows = batch.len();
    if let Some(p) = pool {
        match p.get().await {
            Ok(client) => {
                for v in batch.iter() {
                    if let Err(e) = insert_trade(&client, v).await {
                        error!("db_writer insert_trade error: {}", e);
                    }
                }
                debug!(rows, "db_writer: flushed trades");
            }
            Err(e) => error!("db_writer: could not get DB connection: {}", e),
        }
    } else {
        debug!(rows, "db_writer degraded: trades not persisted");
    }
    batch.clear();
}

async fn flush_candles(pool: &Option<deadpool_postgres::Pool>, batch: &mut Vec<Value>) {
    if batch.is_empty() { return; }
    let rows = batch.len();
    if let Some(p) = pool {
        match p.get().await {
            Ok(client) => {
                for v in batch.iter() {
                    if let Err(e) = insert_candle(&client, v).await {
                        error!("db_writer insert_candle error: {}", e);
                    }
                }
                debug!(rows, "db_writer: flushed candles");
            }
            Err(e) => error!("db_writer: could not get DB connection: {}", e),
        }
    } else {
        debug!(rows, "db_writer degraded: candles not persisted");
    }
    batch.clear();
}

async fn flush_micro(pool: &Option<deadpool_postgres::Pool>, batch: &mut Vec<Value>) {
    if batch.is_empty() { return; }
    let rows = batch.len();
    if let Some(p) = pool {
        match p.get().await {
            Ok(client) => {
                for v in batch.iter() {
                    if let Err(e) = insert_microstructure(&client, v).await {
                        error!("db_writer insert_microstructure error: {}", e);
                    }
                }
                debug!(rows, "db_writer: flushed microstructure");
            }
            Err(e) => error!("db_writer: could not get DB connection: {}", e),
        }
    } else {
        debug!(rows, "db_writer degraded: microstructure not persisted");
    }
    batch.clear();
}
