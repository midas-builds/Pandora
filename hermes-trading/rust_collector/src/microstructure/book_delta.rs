//! Book Delta — velocidade da pressão do order book.
//!
//! Lê eventos "book_snapshot" do broadcast (produzidos por binance.rs).
//! Mantém VecDeque<(ts_ms, delta)> onde:
//!   delta = (bid_vol - ask_vol) / (bid_vol + ask_vol)   ∈ [-1, +1]
//!
//! velocity() = slope linear (OLS) das últimas N amostras.
//!   Slope positivo → pressão compradora crescendo.
//!   Slope negativo → pressão vendedora crescendo.
//!
//! Publica book_delta_velocity em hermes:microstructure:{sym} a cada 5s.

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

const MAX_SAMPLES:        usize = 30;   // keep last 30 snapshots (~3s at 100ms)
const PUBLISH_INTERVAL_S: u64  = 5;
const REDIS_TTL:          i64  = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Linear slope (OLS) over a slice of (x, y) pairs
// ─────────────────────────────────────────────────────────────────────────────

fn linear_slope(data: &[(f64, f64)]) -> f64 {
    let n = data.len() as f64;
    if n < 2.0 { return 0.0; }

    let mean_x = data.iter().map(|(x, _)| x).sum::<f64>() / n;
    let mean_y = data.iter().map(|(_, y)| y).sum::<f64>() / n;

    let num: f64 = data.iter().map(|(x, y)| (x - mean_x) * (y - mean_y)).sum();
    let den: f64 = data.iter().map(|(x, _)| (x - mean_x).powi(2)).sum();

    if den == 0.0 { 0.0 } else { num / den }
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol calculator
// ─────────────────────────────────────────────────────────────────────────────

struct BookDeltaCalc {
    samples: VecDeque<(i64, f64)>,  // (ts_ms, delta)
}

impl BookDeltaCalc {
    fn new() -> Self {
        Self { samples: VecDeque::with_capacity(MAX_SAMPLES + 1) }
    }

    fn push(&mut self, ts_ms: i64, bid_vol: f64, ask_vol: f64) {
        let total = bid_vol + ask_vol;
        let delta = if total > 0.0 { (bid_vol - ask_vol) / total } else { 0.0 };
        if self.samples.len() >= MAX_SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back((ts_ms, delta));
    }

    /// OLS slope of delta over time (normalised to per-second).
    fn velocity(&self) -> f64 {
        if self.samples.len() < 2 { return 0.0; }
        // Normalise ts to seconds from first sample so slope is per-second
        let t0 = self.samples.front().map(|(t, _)| *t).unwrap_or(0);
        let pairs: Vec<(f64, f64)> = self.samples.iter()
            .map(|&(ts, d)| (((ts - t0) as f64) / 1000.0, d))
            .collect();
        linear_slope(&pairs)
    }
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

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, mut rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("book_delta starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    let mut calcs: HashMap<String, BookDeltaCalc> = cfg.general.symbols
        .iter()
        .map(|s| (s.to_uppercase(), BookDeltaCalc::new()))
        .collect();

    let mut publish_interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        if val.get("event_type").and_then(Value::as_str) == Some("book_snapshot") {
                            let sym     = val["symbol"].as_str().unwrap_or("").to_uppercase();
                            let bid_vol = val["bid_vol_usd"].as_f64().unwrap_or(0.0);
                            let ask_vol = val["ask_vol_usd"].as_f64().unwrap_or(0.0);
                            let ts      = val["ts_ms"].as_i64().unwrap_or_else(now_ms);
                            if let Some(calc) = calcs.get_mut(&sym) {
                                calc.push(ts, bid_vol, ask_vol);
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!("book_delta lagged {n}"),
                    Err(_) => break,
                }
            }

            _ = publish_interval.tick() => {
                for (sym, calc) in &calcs {
                    let velocity = calc.velocity();
                    let key      = format!("hermes:microstructure:{}", sym.to_lowercase());
                    let ts_ms    = now_ms();

                    let _: Result<(), _> = conn.hset_multiple(&key, &[
                        ("book_delta_velocity", velocity.to_string()),
                        ("book_delta_updated",  ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&key, REDIS_TTL).await;

                    debug!(symbol = %sym, velocity, "Book delta published");
                }
            }
        }
    }

    Ok(())
}
