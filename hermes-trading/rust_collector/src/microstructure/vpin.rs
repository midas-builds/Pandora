//! VPIN — Volume-Synchronized Probability of Informed Trading.
//!
//! Algoritmo:
//!   1. Cada trade (qty_usd, is_buyer_maker) é acumulado no bucket corrente.
//!   2. Quando bucket_vol >= bucket_size_usd → fechar bucket, guardar tau = buy_vol / total_vol.
//!   3. VPIN = média de |2*tau - 1| sobre os últimos window_buckets.
//!
//! Lê eventos "agg_trade" do broadcast channel (produzidos por binance.rs).
//! Mantém calculadores independentes por símbolo.
//!
//! Publica em hermes:microstructure:{sym} (Hash, TTL 10s) a cada 5s.

use crate::config::{AppConfig, VpinConfig};
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

const PUBLISH_INTERVAL_S: u64 = 5;
const REDIS_TTL: i64 = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol VPIN calculator
// ─────────────────────────────────────────────────────────────────────────────

struct VpinCalc {
    cfg:          VpinConfig,
    // Current bucket
    bucket_buy:   f64,
    bucket_total: f64,
    // Closed buckets (tau values)
    taus:         VecDeque<f64>,
}

impl VpinCalc {
    fn new(cfg: VpinConfig) -> Self {
        let cap = cfg.window_buckets as usize;
        Self {
            cfg,
            bucket_buy:   0.0,
            bucket_total: 0.0,
            taus:         VecDeque::with_capacity(cap + 1),
        }
    }

    /// Push a single trade into the calculator.
    fn push_trade(&mut self, qty_usd: f64, is_buyer_maker: bool) {
        // buyer_maker = true → aggressor is the SELLER
        let buy_ratio = if !is_buyer_maker { 1.0 } else { 0.0 };
        let buy_vol = qty_usd * buy_ratio;

        self.bucket_buy   += buy_vol;
        self.bucket_total += qty_usd;

        // Close bucket when full
        while self.bucket_total >= self.cfg.bucket_size_usd {
            let overflow = self.bucket_total - self.cfg.bucket_size_usd;

            // Fix: To calculate exact tau, we need to subtract the overflow's buy_vol
            // The overflow entirely came from the current trade, so its ratio is buy_ratio
            let overflow_buy = overflow * buy_ratio;

            let bucket_exact_buy = self.bucket_buy - overflow_buy;
            let bucket_exact_total = self.cfg.bucket_size_usd;

            let tau = if bucket_exact_total > 0.0 {
                bucket_exact_buy / bucket_exact_total
            } else {
                0.5
            };

            let cap = self.cfg.window_buckets as usize;
            if self.taus.len() >= cap {
                self.taus.pop_front();
            }
            self.taus.push_back(tau);

            // Carry overflow into next bucket
            self.bucket_total = overflow;
            self.bucket_buy   = overflow_buy;
        }
    }

    /// Current VPIN = mean of |2*tau - 1| over window_buckets.
    fn current_vpin(&self) -> f64 {
        if self.taus.is_empty() {
            return 0.5; // uninformed default
        }
        let sum: f64 = self.taus.iter().map(|&tau| (2.0 * tau - 1.0).abs()).sum();
        sum / self.taus.len() as f64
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
    info!("vpin starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    // Build per-symbol calculator
    let mut calcs: HashMap<String, VpinCalc> = cfg.general.symbols
        .iter()
        .map(|sym| {
            let vcfg = cfg.vpin_for_symbol(sym);
            (sym.to_uppercase(), VpinCalc::new(vcfg))
        })
        .collect();

    let mut publish_interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        if val.get("event_type").and_then(Value::as_str) == Some("agg_trade") {
                            let sym    = val["symbol"].as_str().unwrap_or("").to_uppercase();
                            let qty    = val["qty_usd"].as_f64().unwrap_or(0.0);
                            let maker  = val["is_buyer_maker"].as_bool().unwrap_or(false);
                            if let Some(calc) = calcs.get_mut(&sym) {
                                calc.push_trade(qty, maker);
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("vpin lagged {n} messages");
                    }
                    Err(_) => break,
                }
            }

            _ = publish_interval.tick() => {
                for (sym, calc) in &calcs {
                    let vpin  = calc.current_vpin();
                    let key   = format!("hermes:microstructure:{}", sym.to_lowercase());
                    let ts_ms = now_ms();

                    let _: Result<(), _> = conn.hset_multiple(&key, &[
                        ("vpin",          vpin.to_string()),
                        ("vpin_updated",  ts_ms.to_string()),
                    ]).await;
                    // TTL is refreshed by session_state.rs which publishes the full hash;
                    // here we just update the vpin field; expire if key is new.
                    let _: Result<i64, _> = conn.expire::<_, i64>(&key, REDIS_TTL).await;

                    debug!(symbol = %sym, vpin, "VPIN published");
                }
            }
        }
    }

    Ok(())
}
