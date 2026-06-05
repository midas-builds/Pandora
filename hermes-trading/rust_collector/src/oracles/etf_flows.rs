//! ETF Flows Oracle — Loop 4h.
//!
//! Fonte: Alpha Vantage TIME_SERIES_DAILY para IBIT e FBTC.
//! Calcula: etf_flow_btc_24h_usd  (soma dos volumes × preço dos 2 ETFs)
//!
//! Merge em hermes:macro com TTL 65min.
//! Requer ALPHA_VANTAGE_API_KEY no .env.
//! Sem chave: opera degradado (publica 0.0 + warning).

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{error, info, warn};

const LOOP_INTERVAL_S: u64 = 14_400; // 4h
const HTTP_TIMEOUT_S:  u64 = 15;
const REDIS_TTL:       i64 = 3900;

const AV_BASE: &str = "https://www.alphavantage.co/query";
const ETF_SYMBOLS: [&str; 2] = ["IBIT", "FBTC"];

// ─────────────────────────────────────────────────────────────────────────────
// Alpha Vantage shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct AvResponse {
    #[serde(rename = "Time Series (Daily)")]
    time_series: Option<HashMap<String, AvDailyBar>>,
}

#[derive(Debug, Deserialize)]
struct AvDailyBar {
    #[serde(rename = "4. close")]
    close:  String,
    #[serde(rename = "5. volume")]
    volume: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await.context("Redis")
}

/// Fetch latest daily bar for a ticker and return (close, volume).
async fn fetch_av_latest(
    http: &reqwest::Client,
    ticker: &str,
    api_key: &str,
) -> Result<(f64, f64)> {
    let url = format!(
        "{}?function=TIME_SERIES_DAILY&symbol={}&apikey={}&outputsize=compact",
        AV_BASE, ticker, api_key
    );

    let body: AvResponse = http
        .get(&url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .send()
        .await
        .context("AV HTTP")?
        .json()
        .await
        .context("AV JSON")?;

    let ts = body.time_series.context("No Time Series in AV response")?;

    // Most recent date = lexicographically largest key (YYYY-MM-DD)
    let latest = ts
        .iter()
        .max_by_key(|(k, _)| k.clone())
        .context("Empty time series")?;

    let close:  f64 = latest.1.close.parse().unwrap_or(0.0);
    let volume: f64 = latest.1.volume.parse().unwrap_or(0.0);

    Ok((close, volume))
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_etf_flows starting — loop {}s", LOOP_INTERVAL_S);

    let api_key = std::env::var("ALPHA_VANTAGE_API_KEY").ok();
    if api_key.is_none() {
        warn!("ALPHA_VANTAGE_API_KEY not set — ETF oracle running in degraded mode (0.0)");
    }

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        let key_str = match &api_key {
            Some(k) => k.clone(),
            None => {
                // Degrade gracefully
                let _: Result<(), _> = conn.hset_multiple("hermes:macro", &[
                    ("etf_flow_btc_24h_usd", "0.0".to_string()),
                    ("etf_updated_at_ms",     now_ms().to_string()),
                ]).await;
                continue;
            }
        };

        let mut total_flow_usd = 0.0_f64;
        let mut per_etf: Vec<Value> = Vec::new();

        for etf in &ETF_SYMBOLS {
            // Rate-limit: AV free tier = 5 requests/min
            tokio::time::sleep(Duration::from_secs(13)).await;

            match fetch_av_latest(&http, etf, &key_str).await {
                Ok((close, volume)) => {
                    let flow_usd = close * volume;
                    total_flow_usd += flow_usd;
                    per_etf.push(json!({ "etf": etf, "close": close, "volume": volume, "flow_usd": flow_usd }));
                    info!(etf, close, volume, flow_usd, "ETF bar fetched");
                }
                Err(e) => error!(etf, error = %e, "ETF fetch failed"),
            }
        }

        let ts_ms = now_ms();

        let _: Result<(), _> = conn.hset_multiple("hermes:macro", &[
            ("etf_flow_btc_24h_usd", total_flow_usd.to_string()),
            ("etf_updated_at_ms",    ts_ms.to_string()),
        ]).await;
        let _: Result<i64, _> = conn.expire::<_, i64>("hermes:macro", REDIS_TTL).await;

        let event = json!({
            "event_type":            "etf_flows_update",
            "etf_flow_btc_24h_usd": total_flow_usd,
            "per_etf":               per_etf,
        });
        let _ = tx.send(event);

        info!(total_flow_usd, "ETF flows updated");
    }
}
