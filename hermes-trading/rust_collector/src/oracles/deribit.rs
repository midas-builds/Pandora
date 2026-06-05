//! Deribit Oracle — Loop 5 minutes.
//!
//! Endpoint (no API key required):
//!   GET https://www.deribit.com/api/v2/public/get_book_summary_by_currency
//!       ?currency=BTC&kind=option
//!
//! Calculates:
//!   total_put_oi    — sum of OI for all put options
//!   total_call_oi   — sum of OI for all call options
//!   put_call_ratio  = total_put_oi / total_call_oi
//!   max_pain        — strike price that causes maximum loss to option holders
//!   iv_30d          — implied volatility of the closest-to-30-day ATM option
//!
//! Publishes:
//!   hermes:deribit  (Hash, TTL 360s = 6min)

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ── Timing ─────────────────────────────────────────────────────────────────
const LOOP_INTERVAL_S: u64 = 300;  // 5 minutes
const HTTP_TIMEOUT_S:  u64 = 15;
const REDIS_TTL:       i64 = 360;  // 6 minutes

const DERIBIT_BASE: &str = "https://www.deribit.com/api/v2/public";

// ─────────────────────────────────────────────────────────────────────────────
// API response shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct DeribitResponse {
    result: Vec<BookSummary>,
}

#[derive(Debug, Deserialize)]
struct BookSummary {
    instrument_name:   String,
    open_interest:     f64,
    mid_price:         Option<f64>,
    mark_iv:           Option<f64>,
    expiration_ts:     Option<i64>,    // ms timestamp
    strike:            Option<f64>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Option parsing helpers
// ─────────────────────────────────────────────────────────────────────────────

/// Parse option type from instrument name, e.g. "BTC-28MAR25-100000-P" → 'P'
fn option_type(name: &str) -> Option<char> {
    name.rsplit('-').next().and_then(|s| s.chars().next())
}

/// Parse strike from instrument name, e.g. "BTC-28MAR25-100000-P" → 100000.0
fn parse_strike(name: &str) -> Option<f64> {
    let parts: Vec<&str> = name.split('-').collect();
    if parts.len() >= 3 {
        parts[parts.len() - 2].parse().ok()
    } else {
        None
    }
}

/// Days to expiry from now.
fn days_to_expiry(expiry_ms: i64) -> f64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let diff_ms = expiry_ms - now_ms;
    (diff_ms.max(0) as f64) / (1000.0 * 60.0 * 60.0 * 24.0)
}

// ─────────────────────────────────────────────────────────────────────────────
// Calculations
// ─────────────────────────────────────────────────────────────────────────────

struct DeribitMetrics {
    total_put_oi:    f64,
    total_call_oi:   f64,
    put_call_ratio:  f64,
    max_pain:        f64,
    iv_30d:          f64,
}

fn compute_metrics(summaries: &[BookSummary], current_price: f64) -> DeribitMetrics {
    let mut total_put_oi  = 0.0_f64;
    let mut total_call_oi = 0.0_f64;

    // Collect (strike, put_oi, call_oi) for max-pain
    let mut put_oi_by_strike:  std::collections::HashMap<u64, f64> = Default::default();
    let mut call_oi_by_strike: std::collections::HashMap<u64, f64> = Default::default();
    let mut all_strikes: std::collections::HashSet<u64> = Default::default();

    // For iv_30d: find the ATM option closest to 30 days to expiry
    let mut best_iv_dist = f64::MAX;
    let mut iv_30d = 0.0_f64;

    for s in summaries {
        let opt_type = match option_type(&s.instrument_name) {
            Some(c) => c,
            None    => continue,
        };
        let strike = match parse_strike(&s.instrument_name) {
            Some(k) => k,
            None    => continue,
        };
        let strike_key = strike as u64;

        match opt_type {
            'P' | 'p' => {
                total_put_oi += s.open_interest;
                *put_oi_by_strike.entry(strike_key).or_insert(0.0) += s.open_interest;
                all_strikes.insert(strike_key);
            }
            'C' | 'c' => {
                total_call_oi += s.open_interest;
                *call_oi_by_strike.entry(strike_key).or_insert(0.0) += s.open_interest;
                all_strikes.insert(strike_key);
            }
            _ => {}
        }

        // IV candidate for 30d: ATM + closest to 30 DTE
        if let (Some(expiry_ms), Some(iv)) = (s.expiration_ts, s.mark_iv) {
            let dte  = days_to_expiry(expiry_ms);
            let atm_dist   = ((strike - current_price) / current_price).abs();
            let dte_dist   = (dte - 30.0).abs();
            // composite score: penalise out-of-money and far-from-30d
            let score = atm_dist * 5.0 + dte_dist / 30.0;
            if score < best_iv_dist {
                best_iv_dist = score;
                iv_30d = iv;
            }
        }
    }

    // Max pain: strike where total option payout to buyers is minimized
    // (maximizing the pain of option buyers by minimizing their total intrinsic value at expiry)
    let put_call_ratio = if total_call_oi > 0.0 {
        total_put_oi / total_call_oi
    } else {
        1.0
    };

    let mut max_pain = current_price;
    let mut min_pain_value = f64::MAX;

    let mut strikes: Vec<u64> = all_strikes.into_iter().collect();
    strikes.sort_unstable();

    for &strike_key in &strikes {
        let strike = strike_key as f64;

        // Intrinsic value payout for put holders if price = strike:
        //   all puts with K > strike: (K - strike) × OI
        let put_pain: f64 = strikes.iter()
            .filter(|&&k| k > strike_key)
            .map(|&k| {
                let k_f = k as f64;
                let oi  = put_oi_by_strike.get(&k).copied().unwrap_or(0.0);
                (k_f - strike) * oi
            })
            .sum();

        // Intrinsic value payout for call holders if price = strike:
        //   all calls with K < strike: (strike - K) × OI
        let call_pain: f64 = strikes.iter()
            .filter(|&&k| k < strike_key)
            .map(|&k| {
                let k_f = k as f64;
                let oi  = call_oi_by_strike.get(&k).copied().unwrap_or(0.0);
                (strike - k_f) * oi
            })
            .sum();

        let total_pain = put_pain + call_pain;
        if total_pain < min_pain_value {
            min_pain_value = total_pain;
            max_pain = strike;
        }
    }

    DeribitMetrics {
        total_put_oi,
        total_call_oi,
        put_call_ratio,
        max_pain,
        iv_30d,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Redis / HTTP helpers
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

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_deribit starting — loop {}s", LOOP_INTERVAL_S);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()
        .context("Build HTTP client")?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));

    // Currencies to fetch (BTC always; ETH if ETHUSDT in symbols)
    let currencies: Vec<&str> = {
        let mut c = vec!["BTC"];
        if cfg.general.symbols.iter().any(|s| s.contains("ETH")) {
            c.push("ETH");
        }
        c
    };

    loop {
        interval.tick().await;

        for currency in &currencies {
            // Read current spot price from oracle_snapshot for max-pain calc
            let current_price: f64 = conn
                .hget::<_, _, Option<String>>(
                    "hermes:oracle_snapshot",
                    format!("{}usdt_bybit_price", currency.to_lowercase()),
                )
                .await
                .ok()
                .flatten()
                .and_then(|s| s.parse().ok())
                .unwrap_or(50_000.0); // safe fallback

            let url = format!(
                "{}/get_book_summary_by_currency?currency={}&kind=option",
                DERIBIT_BASE, currency
            );

            match http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    match resp.json::<DeribitResponse>().await {
                        Ok(dr) => {
                            let m = compute_metrics(&dr.result, current_price);

                            debug!(
                                currency,
                                put_oi    = m.total_put_oi,
                                call_oi   = m.total_call_oi,
                                pc_ratio  = m.put_call_ratio,
                                max_pain  = m.max_pain,
                                iv_30d    = m.iv_30d,
                                "Deribit metrics"
                            );

                            let key     = format!("hermes:deribit:{}", currency.to_lowercase());
                            let ts_ms   = now_ms();

                            let _: Result<(), _> = conn.hset_multiple(&key, &[
                                ("put_call_ratio",  m.put_call_ratio.to_string()),
                                ("total_put_oi",    m.total_put_oi.to_string()),
                                ("total_call_oi",   m.total_call_oi.to_string()),
                                ("max_pain_usd",    m.max_pain.to_string()),
                                ("iv_30d",          m.iv_30d.to_string()),
                                ("updated_at_ms",   ts_ms.to_string()),
                            ]).await;
                            let _: Result<i64, _> = conn.expire::<_, i64>(&key, REDIS_TTL).await;

                            // Also merge into hermes:deribit global hash
                            let global_key = "hermes:deribit";
                            let c_lc = currency.to_lowercase();
                            let _: Result<(), _> = conn.hset_multiple(global_key, &[
                                (format!("{}_put_call_ratio", c_lc), m.put_call_ratio.to_string()),
                                (format!("{}_total_put_oi",   c_lc), m.total_put_oi.to_string()),
                                (format!("{}_total_call_oi",  c_lc), m.total_call_oi.to_string()),
                                (format!("{}_max_pain_usd",   c_lc), m.max_pain.to_string()),
                                (format!("{}_iv_30d",         c_lc), m.iv_30d.to_string()),
                                ("updated_at_ms".to_string(),        ts_ms.to_string()),
                            ]).await;
                            let _: Result<i64, _> = conn.expire::<_, i64>(global_key, REDIS_TTL).await;

                            let event = json!({
                                "event_type":    "deribit_update",
                                "currency":      currency,
                                "pc_ratio":      m.put_call_ratio,
                                "total_put_oi":  m.total_put_oi,
                                "total_call_oi": m.total_call_oi,
                                "max_pain_usd":  m.max_pain,
                                "iv_30d":        m.iv_30d,
                            });
                            let _ = tx.send(event);

                            info!(currency, pc_ratio = m.put_call_ratio, "Deribit updated");
                        }
                        Err(e) => error!(currency, error = %e, "Deribit JSON parse error"),
                    }
                }
                Ok(resp) => {
                    warn!(currency, status = %resp.status(), "Deribit HTTP error");
                }
                Err(e) => {
                    error!(currency, error = %e, "Deribit request failed");
                }
            }
        }
    }
}
