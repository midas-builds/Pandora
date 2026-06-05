//! Coinglass Oracle — Loop 5 minutes.
//!
//! Endpoints (public API):
//!   /api/futures/fundingRate/chart?symbol={SYM}&type=C
//!   /api/futures/globalLongShortAccountRatio/chart?symbol={SYM}&timeType=0&time=0
//!
//! Publishes:
//!   hermes:coinglass  (Hash, TTL 360s = 6min)
//!     bybit_funding, okx_funding, binance_funding  (per exchange)
//!     ls_ratio_{sym}                                (long/short ratio)
//!     updated_at_ms
//!
//! Rate limiting: HTTP 429 → wait 60s before retry.

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ── Timing ────────────────────────────────────────────────────────────────
const LOOP_INTERVAL_S:  u64 = 300;   // 5 minutes
const HTTP_TIMEOUT_S:   u64 = 15;
const RETRY_429_S:      u64 = 60;    // wait after rate-limit
const REDIS_TTL:        i64 = 360;   // 6 minutes

// Coinglass public base URL (no API key for basic endpoints)
const CG_BASE: &str = "https://open-api.coinglass.com/public/v2";

// ─────────────────────────────────────────────────────────────────────────────
// API response shapes
// ─────────────────────────────────────────────────────────────────────────────

/// Generic Coinglass envelope
#[derive(Debug, Deserialize)]
struct CgResponse<T> {
    data: Option<T>,
    msg:  Option<String>,
}

/// Funding rate list item from Coinglass
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct FundingItem {
    symbol:         Option<String>,
    #[serde(rename = "exchangeName")]
    exchange_name:  Option<String>,
    #[serde(rename = "uMarginList")]
    u_margin_list:  Option<Vec<FundingEntry>>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct FundingEntry {
    #[serde(rename = "fundingRate")]
    funding_rate:   Option<f64>,
    #[serde(rename = "exchangeName")]
    exchange_name:  Option<String>,
}

/// Long/Short ratio item
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct LsItem {
    symbol:          Option<String>,
    #[serde(rename = "longAccount")]
    long_account:    Option<f64>,
    #[serde(rename = "shortAccount")]
    short_account:   Option<f64>,
    #[serde(rename = "longShortRatio")]
    ls_ratio:        Option<f64>,
    #[serde(rename = "exchangeName")]
    exchange_name:   Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol collected data
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Default)]
struct SymbolData {
    bybit_funding:   f64,
    okx_funding:     f64,
    binance_funding: f64,
    ls_ratio_agg:    f64,
}

// ─────────────────────────────────────────────────────────────────────────────
// HTTP helpers with 429-aware retry
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)
        .context("Redis client")?
        .get_multiplexed_tokio_connection()
        .await
        .context("Redis connect")
}

/// GET with automatic retry-after-60s on HTTP 429.
/// Returns the parsed JSON Value, or an error.
async fn cg_get(
    http: &reqwest::Client,
    url: &str,
    api_key: Option<&str>,
) -> Result<Value> {
    loop {
        let mut req = http.get(url).timeout(Duration::from_secs(HTTP_TIMEOUT_S));
        if let Some(key) = api_key {
            req = req.header("coinglassSecret", key);
        }

        let resp = req.send().await.context("HTTP GET")?;

        if resp.status().as_u16() == 429 {
            warn!(url, "Coinglass rate-limited (429) — waiting {}s", RETRY_429_S);
            tokio::time::sleep(Duration::from_secs(RETRY_429_S)).await;
            continue; // retry
        }

        let status = resp.status();
        let body: Value = resp.json().await.context("JSON parse")?;

        if !status.is_success() {
            return Err(anyhow::anyhow!(
                "Coinglass HTTP {}: {}",
                status,
                body.get("msg").and_then(Value::as_str).unwrap_or("?")
            ));
        }

        return Ok(body);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Fetch funding rates from Coinglass
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_funding(
    http: &reqwest::Client,
    symbol: &str,
    api_key: Option<&str>,
) -> Result<(f64, f64, f64)> {
    // Strip "USDT" suffix for Coinglass symbol format (e.g. "BTC")
    let cg_sym = symbol.trim_end_matches("USDT");
    let url = format!("{}/indicator/funding_rates_oi?symbol={}", CG_BASE, cg_sym);

    let body = cg_get(http, &url, api_key).await?;

    let mut bybit_fr   = 0.0_f64;
    let mut okx_fr     = 0.0_f64;
    let mut binance_fr = 0.0_f64;

    // Navigate the response — Coinglass layout varies; try common paths
    if let Some(data) = body.get("data").and_then(|d| d.as_array()) {
        for item in data {
            let exchange = item.get("exchangeName")
                .or_else(|| item.get("exchange"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_lowercase();

            let rate = item.get("fundingRate")
                .or_else(|| item.get("rate"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0);

            match exchange.as_str() {
                e if e.contains("bybit")   => bybit_fr   = rate,
                e if e.contains("okx")     => okx_fr     = rate,
                e if e.contains("binance") => binance_fr = rate,
                _ => {}
            }
        }
    }

    debug!(symbol, bybit_fr, okx_fr, binance_fr, "Funding rates fetched");
    Ok((bybit_fr, okx_fr, binance_fr))
}

// ─────────────────────────────────────────────────────────────────────────────
// Fetch long/short ratio from Coinglass
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_ls_ratio(
    http: &reqwest::Client,
    symbol: &str,
    api_key: Option<&str>,
) -> Result<f64> {
    let cg_sym = symbol.trim_end_matches("USDT");
    let url = format!(
        "{}/indicator/long_short_ratio?symbol={}&time_type=h1&limit=1",
        CG_BASE, cg_sym
    );

    let body = cg_get(http, &url, api_key).await?;

    // Try to extract the most recent aggregated L/S ratio
    let ratio = body
        .get("data")
        .and_then(|d| d.as_array())
        .and_then(|a| a.first())
        .and_then(|item| {
            item.get("longShortRatio")
                .or_else(|| item.get("ratio"))
                .and_then(Value::as_f64)
        })
        .unwrap_or(1.0);

    debug!(symbol, ls_ratio = ratio, "L/S ratio fetched");
    Ok(ratio)
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_coinglass starting — loop {}s", LOOP_INTERVAL_S);

    // Optional API key from environment
    let api_key_env = std::env::var("COINGLASS_API_KEY").ok();
    let api_key: Option<&str> = api_key_env.as_deref();

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .user_agent("hermes-collector/0.1")
        .build()
        .context("Build HTTP client")?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    let symbols = cfg.general.symbols.clone();

    loop {
        interval.tick().await;

        let mut all_data: std::collections::HashMap<String, SymbolData> = Default::default();

        for sym in &symbols {
            let mut sd = SymbolData::default();

            // Funding rates
            match fetch_funding(&http, sym, api_key).await {
                Ok((b, o, n)) => {
                    sd.bybit_funding   = b;
                    sd.okx_funding     = o;
                    sd.binance_funding = n;
                }
                Err(e) => warn!(symbol = %sym, error = %e, "Coinglass funding fetch failed"),
            }

            // L/S ratio — add a small pause between requests
            tokio::time::sleep(Duration::from_millis(500)).await;

            match fetch_ls_ratio(&http, sym, api_key).await {
                Ok(ratio) => sd.ls_ratio_agg = ratio,
                Err(e)    => warn!(symbol = %sym, error = %e, "Coinglass L/S fetch failed"),
            }

            all_data.insert(sym.clone(), sd);
        }

        // Publish to Redis
        let ts_ms = now_ms();
        let key   = "hermes:coinglass";

        let mut fields: Vec<(String, String)> = vec![
            ("updated_at_ms".into(), ts_ms.to_string()),
        ];

        for (sym, sd) in &all_data {
            let s = sym.to_lowercase();
            fields.push((format!("{}_bybit_funding",   s), sd.bybit_funding.to_string()));
            fields.push((format!("{}_okx_funding",     s), sd.okx_funding.to_string()));
            fields.push((format!("{}_binance_funding", s), sd.binance_funding.to_string()));
            fields.push((format!("{}_ls_ratio",        s), sd.ls_ratio_agg.to_string()));
        }

        let field_refs: Vec<(&str, &str)> = fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();

        let _: Result<(), _> = conn.hset_multiple(key, &field_refs).await;
        let _: Result<i64, _> = conn.expire::<_, i64>(key, REDIS_TTL).await;

        // Broadcast internal event
        for (sym, sd) in &all_data {
            let event = json!({
                "event_type":       "coinglass_update",
                "symbol":           sym,
                "bybit_funding":    sd.bybit_funding,
                "okx_funding":      sd.okx_funding,
                "binance_funding":  sd.binance_funding,
                "ls_ratio_agg":     sd.ls_ratio_agg,
            });
            let _ = tx.send(event);
        }

        info!(symbols = symbols.len(), "Coinglass updated");
    }
}
