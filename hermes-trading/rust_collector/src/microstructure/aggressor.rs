//! Aggressor — Buy/Sell ratio de trades agressivos (janela deslizante 30s).
//!
//! Lê eventos "agg_trade" do broadcast.
//! Mantém VecDeque<(ts_ms, qty_usd, is_buy)> com evicção por janela de 30s.
//! ratio() = buy_vol / total_vol  (default 0.5 se vazio).
//!
//! Publica campo buy_sell_aggressor_ratio em hermes:microstructure:{sym} a cada 5s.

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

const WINDOW_MS:          i64 = 30_000;   // 30 segundos
const PUBLISH_INTERVAL_S: u64 = 5;
const REDIS_TTL:          i64 = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol calculator
// ─────────────────────────────────────────────────────────────────────────────

struct AggressorCalc {
    // (ts_ms, qty_usd, is_buy)
    entries: VecDeque<(i64, f64, bool)>,
    running_buy_vol: f64,
    running_total_vol: f64,
}

impl AggressorCalc {
    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            running_buy_vol: 0.0,
            running_total_vol: 0.0,
        }
    }

    fn push(&mut self, ts_ms: i64, qty_usd: f64, is_buyer_maker: bool) {
        // is_buyer_maker = true → the aggressor is the SELLER → not a buy aggressor
        let is_buy = !is_buyer_maker;
        self.entries.push_back((ts_ms, qty_usd, is_buy));

        self.running_total_vol += qty_usd;
        if is_buy {
            self.running_buy_vol += qty_usd;
        }

        self.evict(ts_ms);
    }

    fn evict(&mut self, now_ms: i64) {
        while let Some(&(ts, qty, is_buy)) = self.entries.front() {
            if now_ms - ts > WINDOW_MS {
                self.running_total_vol -= qty;
                if is_buy {
                    self.running_buy_vol -= qty;
                }
                self.entries.pop_front();
            } else {
                break;
            }
        }
    }

    fn ratio(&self) -> f64 {
        if self.running_total_vol <= 0.0 { 0.5 } else { self.running_buy_vol / self.running_total_vol }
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
    info!("aggressor starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    let mut calcs: HashMap<String, AggressorCalc> = cfg.general.symbols
        .iter()
        .map(|s| (s.to_uppercase(), AggressorCalc::new()))
        .collect();

    let mut publish_interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        if val.get("event_type").and_then(Value::as_str) == Some("agg_trade") {
                            let sym   = val["symbol"].as_str().unwrap_or("").to_uppercase();
                            let qty   = val["qty_usd"].as_f64().unwrap_or(0.0);
                            let maker = val["is_buyer_maker"].as_bool().unwrap_or(false);
                            let ts    = val["ts_ms"].as_i64().unwrap_or_else(now_ms);
                            if let Some(calc) = calcs.get_mut(&sym) {
                                calc.push(ts, qty, maker);
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!("aggressor lagged {n}"),
                    Err(_) => break,
                }
            }

            _ = publish_interval.tick() => {
                let ts_ms = now_ms();
                for (sym, calc) in &mut calcs {
                    calc.evict(ts_ms); // keep window fresh even without new trades
                    let ratio = calc.ratio();
                    let key   = format!("hermes:microstructure:{}", sym.to_lowercase());

                    let _: Result<(), _> = conn.hset_multiple(&key, &[
                        ("buy_sell_aggressor_ratio", ratio.to_string()),
                        ("aggressor_updated",        ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&key, REDIS_TTL).await;

                    debug!(symbol = %sym, ratio, "Aggressor published");
                }
            }
        }
    }

    Ok(())
}
