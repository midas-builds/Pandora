//! Whale Alert Oracle — Loop 15 minutes.
//!
//! GET https://api.whale-alert.io/v1/transactions
//!     ?min_value=1000000&start={1h_ago}&api_key={KEY}
//!
//! Classifica: exchange_inflow (to.owner_type == "exchange")
//!             vs exchange_outflow (from.owner_type == "exchange")
//!             vs wallet_to_wallet
//!
//! Merge em hermes:macro:
//!   whale_activity        — "accumulation" | "distribution" | "neutral"
//!   whale_alert_recent    — "true" se algum alerta nas últimas 15min
//!   whale_inflow_usd_1h   — soma em USD de inflows p/ exchanges na última 1h
//!   whale_outflow_usd_1h  — soma em USD de outflows de exchanges na última 1h
//!
//! Sem API key: opera em modo degradado (publica "neutral" + log de aviso).

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

const LOOP_INTERVAL_S: u64 = 900;  // 15 min
const HTTP_TIMEOUT_S:  u64 = 10;
const REDIS_TTL:       i64 = 3900; // 65 min (merge with macro)
const LOOKBACK_S:      u64 = 3600; // 1h of transactions

const WHALE_API_BASE: &str = "https://api.whale-alert.io/v1/transactions";

// ─────────────────────────────────────────────────────────────────────────────
// API shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct WhaleResponse {
    transactions: Option<Vec<WhaleTx>>,
}

#[derive(Debug, Deserialize)]
struct WhaleTx {
    amount_usd: Option<f64>,
    from:       Option<WhaleSide>,
    to:         Option<WhaleSide>,
    symbol:     Option<String>,
    timestamp:  Option<i64>,
}

#[derive(Debug, Deserialize)]
struct WhaleSide {
    owner_type: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}
fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await.context("Redis")
}

fn owner_is_exchange(side: &Option<WhaleSide>) -> bool {
    side.as_ref()
        .and_then(|s| s.owner_type.as_deref())
        .map(|t| t == "exchange")
        .unwrap_or(false)
}

fn classify_activity(inflow: f64, outflow: f64, threshold: f64) -> &'static str {
    if inflow == 0.0 && outflow == 0.0 { return "neutral"; }
    if inflow > outflow * 1.5 && inflow > threshold { "distribution" }  // BTC → exchange = bearish
    else if outflow > inflow * 1.5 && outflow > threshold { "accumulation" } // exchange → wallet = bullish
    else { "neutral" }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_whale_alert starting — loop {}s", LOOP_INTERVAL_S);

    let api_key = std::env::var("WHALE_ALERT_API_KEY").ok();
    if api_key.is_none() {
        warn!("WHALE_ALERT_API_KEY not set — whale oracle running in degraded mode");
    }

    let threshold = cfg.thresholds
        .as_ref()
        .map(|t| t.whale_min_usd)
        .unwrap_or(1_000_000.0);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        // Degraded mode: no API key
        let key_str = match &api_key {
            Some(k) => k.clone(),
            None => {
                // Publish neutral so downstream doesn't stale
                let _: Result<(), _> = conn.hset_multiple("hermes:macro", &[
                    ("whale_activity",      "neutral".to_string()),
                    ("whale_alert_recent",  "false".to_string()),
                    ("whale_updated_at_ms", now_ms().to_string()),
                ]).await;
                continue;
            }
        };

        let start = now_s() - LOOKBACK_S;
        let url = format!(
            "{}?min_value={}&start={}&api_key={}",
            WHALE_API_BASE, threshold as u64, start, key_str
        );

        match http.get(&url).send().await {
            Ok(resp) if resp.status().is_success() => {
                match resp.json::<WhaleResponse>().await {
                    Ok(wr) => {
                        let txs = wr.transactions.unwrap_or_default();
                        let recent = !txs.is_empty();

                        let mut inflow_usd  = 0.0_f64;
                        let mut outflow_usd = 0.0_f64;

                        for tx in &txs {
                            let usd = tx.amount_usd.unwrap_or(0.0);
                            // Track BTC/ETH/SOL relevant txs
                            let relevant = tx.symbol.as_deref()
                                .map(|s| matches!(s, "btc" | "eth" | "sol"))
                                .unwrap_or(true);
                            if !relevant { continue; }

                            if owner_is_exchange(&tx.to) {
                                inflow_usd += usd;   // into exchange = distribution signal
                            } else if owner_is_exchange(&tx.from) {
                                outflow_usd += usd;  // out of exchange = accumulation signal
                            }
                        }

                        let activity = classify_activity(inflow_usd, outflow_usd, threshold);
                        let ts_ms    = now_ms();

                        debug!(
                            txs = txs.len(), inflow_usd, outflow_usd,
                            activity, "Whale alert processed"
                        );

                        let _: Result<(), _> = conn.hset_multiple("hermes:macro", &[
                            ("whale_activity",     activity.to_string()),
                            ("whale_alert_recent", recent.to_string()),
                            ("whale_inflow_usd",   inflow_usd.to_string()),
                            ("whale_outflow_usd",  outflow_usd.to_string()),
                            ("whale_updated_at_ms", ts_ms.to_string()),
                        ]).await;
                        let _: Result<i64, _> = conn.expire::<_, i64>("hermes:macro", REDIS_TTL).await;

                        let event = json!({
                            "event_type":        "whale_update",
                            "whale_activity":    activity,
                            "whale_alert_recent": recent,
                            "inflow_usd":        inflow_usd,
                            "outflow_usd":       outflow_usd,
                            "tx_count":          txs.len(),
                        });
                        let _ = tx.send(event);

                        info!(activity, tx_count = txs.len(), "Whale Alert updated");
                    }
                    Err(e) => error!(error = %e, "Whale Alert JSON parse failed"),
                }
            }
            Ok(resp) => warn!(status = %resp.status(), "Whale Alert HTTP error"),
            Err(e)   => error!(error = %e, "Whale Alert request failed"),
        }
    }
}
