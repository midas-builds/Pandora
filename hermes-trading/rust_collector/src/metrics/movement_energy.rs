//! Movement Energy — ATR_percentual_rank_20 × volume_ratio_vs_media_20
//!
//! movement_energy = atr_pct_rank_20 * volume_ratio_20
//!   ∈ [0, 1]  (normalizado)
//!
//! Onde:
//!   atr_pct_rank_20   = rank percentual do ATR atual vs últimas 20 velas 1M (0..1)
//!   volume_ratio_20   = volume_atual / media_volume_20_velas  (capped em 1.0)
//!
//! Lê eventos "new_candle" (timeframe="1m") do broadcast.
//! Mantém buffer rolling de 20 velas por símbolo.
//! Publica movimento_energy em hermes:microstructure:{sym} a cada 5s.

use crate::config::AppConfig;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

const WINDOW:             usize = 20;
const PUBLISH_INTERVAL_S: u64  = 5;
const REDIS_TTL:          i64  = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol rolling buffer
// ─────────────────────────────────────────────────────────────────────────────

struct EnergyCalc {
    // (high, low, close, volume) of last WINDOW 1M candles
    candles: VecDeque<(f64, f64, f64, f64)>,
}

impl EnergyCalc {
    fn new() -> Self { Self { candles: VecDeque::with_capacity(WINDOW + 1) } }

    fn push(&mut self, high: f64, low: f64, close: f64, volume: f64) {
        if self.candles.len() >= WINDOW { self.candles.pop_front(); }
        self.candles.push_back((high, low, close, volume));
    }

    fn compute(&self) -> f64 {
        if self.candles.len() < 2 { return 0.5; }

        // ATR: True Range for each candle (need prev close)
        let trs: Vec<f64> = self.candles
            .iter()
            .zip(self.candles.iter().skip(1))
            .map(|(&(_, _, prev_close, _), &(high, low, _, _))| {
                let tr1 = high - low;
                let tr2 = (high - prev_close).abs();
                let tr3 = (low  - prev_close).abs();
                tr1.max(tr2).max(tr3)
            })
            .collect();

        if trs.is_empty() { return 0.5; }

        let current_tr = *trs.last().unwrap();

        // Percentual rank: how many past TRs are <= current_tr
        let rank = trs.iter().filter(|&&tr| tr <= current_tr).count() as f64 / trs.len() as f64;

        // Volume ratio
        let volumes: Vec<f64> = self.candles.iter().map(|(_, _, _, v)| *v).collect();
        let current_vol = *volumes.last().unwrap_or(&0.0);
        let mean_vol    = volumes.iter().sum::<f64>() / volumes.len() as f64;
        let vol_ratio   = if mean_vol > 0.0 { (current_vol / mean_vol).min(2.0) / 2.0 } else { 0.5 };

        // Movement energy
        (rank * vol_ratio).min(1.0)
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
    info!("movement_energy starting");

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    let mut calcs: HashMap<String, EnergyCalc> = cfg.general.symbols
        .iter()
        .map(|s| (s.to_uppercase(), EnergyCalc::new()))
        .collect();

    let mut publish_interval = tokio::time::interval(Duration::from_secs(PUBLISH_INTERVAL_S));

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        let etype = val.get("event_type").and_then(Value::as_str).unwrap_or("");
                        let tf    = val.get("timeframe").and_then(Value::as_str).unwrap_or("");
                        if etype == "new_candle" && tf == "1m" {
                            let sym    = val["symbol"].as_str().unwrap_or("").to_uppercase();
                            let high   = val["high"].as_f64().unwrap_or(0.0);
                            let low    = val["low"].as_f64().unwrap_or(0.0);
                            let close  = val["close"].as_f64().unwrap_or(0.0);
                            let volume = val["volume"].as_f64().unwrap_or(0.0);
                            if let Some(calc) = calcs.get_mut(&sym) {
                                calc.push(high, low, close, volume);
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!("movement_energy lagged {n}"),
                    Err(_) => break,
                }
            }

            _ = publish_interval.tick() => {
                let ts_ms = now_ms();
                for (sym, calc) in &calcs {
                    let energy = calc.compute();
                    let key    = format!("hermes:microstructure:{}", sym.to_lowercase());

                    let _: Result<(), _> = conn.hset_multiple(&key, &[
                        ("movement_energy",         energy.to_string()),
                        ("movement_energy_updated",  ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&key, REDIS_TTL).await;

                    debug!(symbol = %sym, movement_energy = energy, "Movement energy published");
                }
            }
        }
    }

    Ok(())
}
