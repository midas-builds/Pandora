//! Absorption — detecta quando large orders absorvem pressão sem mover preço.
//!
//! Lógica:
//!   Absorption ocorre quando:
//!     - Há whale wall significativa (bid ou ask)
//!     - O lado oposto está sendo agredido (aggressor ratio indica pressão)
//!     - O preço NÃO se move (delta de preço < 0.05% na janela de observação)
//!
//!   absorption_score ∈ [0, 1]:
//!     0.0 = sem absorção detectada
//!     1.0 = absorção perfeita (wall enorme, pressão forte, preço imóvel)
//!
//! micro_slope = slope linear do preço nas últimas N amostras (sinal de tendência local).
//!
//! Publica absorption_score e micro_slope em hermes:microstructure:{sym} a cada 5s.

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

const MAX_PRICE_SAMPLES:  usize = 20;
const PUBLISH_INTERVAL_S: u64  = 5;
const REDIS_TTL:          i64  = 10;

// Price movement threshold for absorption detection (0.05%)
const PRICE_STILL_THRESHOLD: f64 = 0.0005;

// ─────────────────────────────────────────────────────────────────────────────
// OLS slope helper
// ─────────────────────────────────────────────────────────────────────────────

fn linear_slope(data: &[(f64, f64)]) -> f64 {
    let n = data.len() as f64;
    if n < 2.0 { return 0.0; }
    let mx = data.iter().map(|(x, _)| x).sum::<f64>() / n;
    let my = data.iter().map(|(_, y)| y).sum::<f64>() / n;
    let num: f64 = data.iter().map(|(x, y)| (x - mx) * (y - my)).sum();
    let den: f64 = data.iter().map(|(x, _)| (x - mx).powi(2)).sum();
    if den == 0.0 { 0.0 } else { num / den }
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol state
// ─────────────────────────────────────────────────────────────────────────────

struct AbsorptionState {
    prices:          VecDeque<(i64, f64)>,  // (ts_ms, price)
    last_aggressor:  f64,                    // buy_sell_aggressor_ratio from Redis
    last_bid_wall:   f64,
    last_ask_wall:   f64,
}

impl AbsorptionState {
    fn new() -> Self {
        Self {
            prices:         VecDeque::with_capacity(MAX_PRICE_SAMPLES + 1),
            last_aggressor: 0.5,
            last_bid_wall:  0.0,
            last_ask_wall:  0.0,
        }
    }

    fn push_trade(&mut self, ts_ms: i64, price: f64) {
        if self.prices.len() >= MAX_PRICE_SAMPLES {
            self.prices.pop_front();
        }
        self.prices.push_back((ts_ms, price));
    }

    fn push_book(&mut self, bid_wall: f64, ask_wall: f64) {
        self.last_bid_wall = bid_wall;
        self.last_ask_wall = ask_wall;
    }

    /// Compute absorption_score and micro_slope.
    fn compute(&self) -> (f64, f64) {
        if self.prices.len() < 3 {
            return (0.0, 0.0);
        }

        // micro_slope: OLS slope of price over time (normalised per-second)
        let t0 = self.prices.front().map(|(t, _)| *t).unwrap_or(0);
        let pairs: Vec<(f64, f64)> = self.prices.iter()
            .map(|&(ts, p)| (((ts - t0) as f64) / 1000.0, p))
            .collect();
        let micro_slope = linear_slope(&pairs);

        // Price movement over window
        let first_price = self.prices.front().map(|(_, p)| *p).unwrap_or(0.0);
        let last_price  = self.prices.back().map(|(_, p)| *p).unwrap_or(0.0);
        let price_move  = if first_price > 0.0 {
            ((last_price - first_price) / first_price).abs()
        } else {
            0.0
        };

        // Absorption conditions
        let price_is_still   = price_move < PRICE_STILL_THRESHOLD;
        let has_bid_wall     = self.last_bid_wall > 0.0;
        let has_ask_wall     = self.last_ask_wall > 0.0;
        // Sell aggression into bid wall
        let sell_pressure    = self.last_aggressor < 0.40;
        // Buy aggression into ask wall
        let buy_pressure     = self.last_aggressor > 0.60;

        let absorption_score = if price_is_still {
            if has_bid_wall && sell_pressure {
                // Sellers hitting bid wall — bid absorbing
                let wall_factor  = (self.last_bid_wall / 1_000_000.0).min(1.0);
                let press_factor = (0.40 - self.last_aggressor) / 0.40;
                (wall_factor * 0.5 + press_factor * 0.5).min(1.0)
            } else if has_ask_wall && buy_pressure {
                // Buyers hitting ask wall — ask absorbing
                let wall_factor  = (self.last_ask_wall / 1_000_000.0).min(1.0);
                let press_factor = (self.last_aggressor - 0.60) / 0.40;
                (wall_factor * 0.5 + press_factor * 0.5).min(1.0)
            } else {
                0.0
            }
        } else {
            0.0
        };

        (absorption_score, micro_slope)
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
    info!("absorption starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    let mut states: HashMap<String, AbsorptionState> = cfg.general.symbols
        .iter()
        .map(|s| (s.to_uppercase(), AbsorptionState::new()))
        .collect();

    let mut publish_interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        let event_type = val.get("event_type").and_then(Value::as_str).unwrap_or("");
                        let sym = val.get("symbol").and_then(Value::as_str).unwrap_or("").to_uppercase();

                        if let Some(state) = states.get_mut(&sym) {
                            match event_type {
                                "agg_trade" => {
                                    let price = val["price"].as_f64().unwrap_or(0.0);
                                    let ts    = val["ts_ms"].as_i64().unwrap_or_else(now_ms);
                                    if price > 0.0 { state.push_trade(ts, price); }
                                }
                                "book_snapshot" => {
                                    let bid_wall = val["whale_bid_wall"].as_f64().unwrap_or(0.0);
                                    let ask_wall = val["whale_ask_wall"].as_f64().unwrap_or(0.0);
                                    state.push_book(bid_wall, ask_wall);
                                }
                                _ => {}
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!("absorption lagged {n}"),
                    Err(_) => break,
                }
            }

            _ = publish_interval.tick() => {
                let ts_ms = now_ms();
                for (sym, state) in &mut states {
                    // Read latest aggressor ratio from Redis
                    let micro_key = format!("hermes:microstructure:{}", sym.to_lowercase());
                    if let Ok(Some(ratio_str)) = conn
                        .hget::<_, _, Option<String>>(&micro_key, "buy_sell_aggressor_ratio")
                        .await
                    {
                        state.last_aggressor = ratio_str.parse().unwrap_or(0.5);
                    }

                    let (absorption_score, micro_slope) = state.compute();

                    let _: Result<(), _> = conn.hset_multiple(&micro_key, &[
                        ("absorption_score",  absorption_score.to_string()),
                        ("micro_slope",       micro_slope.to_string()),
                        ("absorption_updated", ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&micro_key, REDIS_TTL).await;

                    debug!(symbol = %sym, absorption_score, micro_slope, "Absorption published");
                }
            }
        }
    }

    Ok(())
}
