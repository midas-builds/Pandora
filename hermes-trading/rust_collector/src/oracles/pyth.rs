//! Pyth Oracle — Loop 3s.
//!
//! Strategy:
//!   Primary  : Pyth Hermes HTTP API (price feeds REST — no SDK crate required).
//!   Fallback : same endpoint retried; on consecutive failures logs ORACLE_OFFLINE alert.
//!
//! Publishes:
//!   hermes:pyth             (Hash, TTL 10s) — per-symbol price + confidence
//!   hermes:oracle_snapshot  (Hash, TTL 10s) — merged snapshot used by executor
//!
//! Feed IDs come from config.toml [pyth_feeds].

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ── Timing ────────────────────────────────────────────────────────────────────
const LOOP_INTERVAL_S: u64 = 3;
const HTTP_TIMEOUT_S:  u64 = 5;
const MAX_FAILURES:    u32 = 5;   // alert after this many consecutive failures
const REDIS_TTL:       i64 = 10;  // seconds

// ── Pyth Hermes REST endpoint ─────────────────────────────────────────────────
// Returns the latest price for a list of feed IDs.
const PYTH_HERMES_URL: &str =
    "https://hermes.pyth.network/v2/updates/price/latest";

// ─────────────────────────────────────────────────────────────────────────────
// API response shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct HermesResponse {
    parsed: Vec<ParsedFeed>,
}

#[derive(Debug, Deserialize)]
struct ParsedFeed {
    id:    String,
    price: PythPrice,
}

#[derive(Debug, Deserialize)]
struct PythPrice {
    price:    String,   // integer string, scaled by expo
    conf:     String,   // confidence interval, same scale
    expo:     i32,
    #[serde(rename = "publish_time")]
    publish_time: i64,
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn scale(raw: &str, expo: i32) -> f64 {
    let mantissa: i64 = raw.parse().unwrap_or(0);
    mantissa as f64 * 10_f64.powi(expo)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    let client = redis::Client::open(url).context("Redis client")?;
    client
        .get_multiplexed_tokio_connection()
        .await
        .context("Redis connect")
}

// ─────────────────────────────────────────────────────────────────────────────
// Fetch prices from Pyth Hermes REST API
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_pyth_prices(
    client: &reqwest::Client,
    feed_ids: &[(&str, &str)],  // [(symbol, feed_id), ...]
) -> Result<Vec<(String, f64, f64, i64)>> {
    // Build query: ?ids[]=0xABC&ids[]=0xDEF
    let mut url = reqwest::Url::parse(PYTH_HERMES_URL)?;
    {
        let mut pairs = url.query_pairs_mut();
        for (_, id) in feed_ids {
            pairs.append_pair("ids[]", id);
        }
    }

    let resp = client
        .get(url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .send()
        .await
        .context("Pyth HTTP request")?
        .error_for_status()
        .context("Pyth HTTP status")?;

    let hermes: HermesResponse = resp.json().await.context("Pyth JSON parse")?;

    // Build a map from feed_id (lowercase, no 0x prefix) → symbol
    let id_to_sym: HashMap<String, String> = feed_ids
        .iter()
        .map(|(sym, id)| {
            let clean = id.trim_start_matches("0x").to_lowercase();
            (clean, sym.to_string())
        })
        .collect();

    let mut results = Vec::new();
    for feed in &hermes.parsed {
        let clean_id = feed.id.trim_start_matches("0x").to_lowercase();
        if let Some(sym) = id_to_sym.get(&clean_id) {
            let price = scale(&feed.price.price, feed.price.expo);
            let conf  = scale(&feed.price.conf,  feed.price.expo);
            results.push((sym.clone(), price, conf, feed.price.publish_time));
        }
    }

    Ok(results)
}

// ─────────────────────────────────────────────────────────────────────────────
// Publish to Redis
// ─────────────────────────────────────────────────────────────────────────────

async fn publish_to_redis(
    conn: &mut redis::aio::MultiplexedConnection,
    symbol: &str,
    price: f64,
    conf: f64,
    publish_time: i64,
    bybit_price: Option<f64>,
) -> Result<()> {
    let conf_interval = conf;
    let deviation_pct = bybit_price.map(|bp| {
        if bp > 0.0 { ((price - bp) / bp).abs() * 100.0 } else { 0.0 }
    }).unwrap_or(0.0);

    let ts_ms = now_ms();

    // hermes:pyth:{symbol}
    let pyth_key = format!("hermes:pyth:{}", symbol.to_lowercase());
    let _: Result<(), _> = conn.hset_multiple(&pyth_key, &[
        ("price",             price.to_string()),
        ("conf",              conf_interval.to_string()),
        ("publish_time",      publish_time.to_string()),
        ("updated_at_ms",     ts_ms.to_string()),
    ]).await;
    let _: Result<i64, _> = conn.expire::<_, i64>(&pyth_key, REDIS_TTL).await;

    // hermes:oracle_snapshot (global merged hash)
    let snap_key = "hermes:oracle_snapshot";
    let sym_lc = symbol.to_lowercase();
    let _: Result<(), _> = conn.hset_multiple(snap_key, &[
        (format!("{}_pyth_price", sym_lc),         price.to_string()),
        (format!("{}_pyth_conf", sym_lc),           conf_interval.to_string()),
        (format!("{}_pyth_deviation_pct", sym_lc),  deviation_pct.to_string()),
        (format!("{}_pyth_publish_time", sym_lc),   publish_time.to_string()),
        (format!("{}_updated_at_ms", sym_lc),        ts_ms.to_string()),
    ]).await;
    let _: Result<i64, _> = conn.expire::<_, i64>(snap_key, REDIS_TTL).await;

    debug!(symbol, price, conf = conf_interval, deviation_pct, "Pyth price published");
    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// Publish ORACLE_OFFLINE alert
// ─────────────────────────────────────────────────────────────────────────────

async fn publish_oracle_offline(
    conn: &mut redis::aio::MultiplexedConnection,
    oracle: &str,
    reason: &str,
) {
    let alert = json!({
        "alert_type": "ORACLE_OFFLINE",
        "oracle":     oracle,
        "reason":     reason,
        "severity":   "high",
        "ts_ms":      now_ms(),
    });
    let _: Result<(), _> = conn.xadd_maxlen(
        "hermes:alerts",
        redis::streams::StreamMaxlen::Approx(500),
        "*",
        &[("data", alert.to_string())],
    ).await;
    warn!(oracle, reason, "ORACLE_OFFLINE alert published");
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_pyth starting — loop {}s", LOOP_INTERVAL_S);

    // Build feed_id list from config
    let pyth_feeds = cfg.pyth_feeds.clone().unwrap_or_default();
    if pyth_feeds.is_empty() {
        warn!("No pyth_feeds configured — oracle_pyth idle");
        loop { tokio::time::sleep(Duration::from_secs(60)).await; }
    }

    // [(symbol, feed_id)]
    let feeds: Vec<(String, String)> = pyth_feeds.into_iter().collect();

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()
        .context("Build HTTP client")?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut failures: u32 = 0;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));

    loop {
        interval.tick().await;

        // Build refs for the HTTP call
        let feed_refs: Vec<(&str, &str)> = feeds
            .iter()
            .map(|(s, id)| (s.as_str(), id.as_str()))
            .collect();

        match fetch_pyth_prices(&http, &feed_refs).await {
            Ok(prices) if !prices.is_empty() => {
                failures = 0;

                for (symbol, price, conf, publish_time) in &prices {
                    // Read current bybit price for deviation calc
                    let bybit_price: Option<f64> = conn
                        .hget::<_, _, Option<String>>(
                            "hermes:oracle_snapshot",
                            format!("{}_bybit_price", symbol.to_lowercase()),
                        )
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.parse().ok());

                    if let Err(e) = publish_to_redis(
                        &mut conn, symbol, *price, *conf, *publish_time, bybit_price,
                    ).await {
                        warn!(symbol, error = %e, "Redis publish failed");
                    }

                    // Broadcast internal event
                    let event = json!({
                        "event_type":       "pyth_price",
                        "symbol":           symbol,
                        "pyth_price":       price,
                        "pyth_conf":        conf,
                        "publish_time":     publish_time,
                    });
                    let _ = tx.send(event);
                }

                info!(
                    symbols = feeds.len(),
                    "Pyth prices updated"
                );
            }
            Ok(_) => {
                warn!("Pyth response contained no parsed feeds");
                failures += 1;
            }
            Err(e) => {
                error!(error = %e, "Pyth fetch failed");
                failures += 1;
                if failures >= MAX_FAILURES {
                    publish_oracle_offline(&mut conn, "pyth", &e.to_string()).await;
                    failures = 0; // reset so we don't spam
                }
            }
        }
    }
}
