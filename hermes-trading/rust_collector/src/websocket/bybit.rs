//! Bybit Futures WebSocket streams.
//!
//! Streams per symbol:
//!   linearInstrumentInfo.{SYM} → funding rate
//!   tickers.{SYM}              → open interest + mark price
//!   liquidation                → liquidation events (all symbols)
//!
//! Funding timing: calculates minutes until next reset at 00:00, 08:00, 16:00 UTC.
//! Publishes hermes:funding_timing (Redis Hash) with {funding_rate, next_reset_in_minutes, risk_level}.
//! When risk_level == "high": publishes FUNDING_RESET_IMMINENT alert.
//!
//! Reconnection: exponential backoff 5→10→20→40→80→160→300s.

use crate::config::AppConfig;
use anyhow::Result;
use chrono::{Timelike, Utc};
use futures_util::{SinkExt, StreamExt};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

// ── Backoff constants ─────────────────────────────────────────────────────────
const BACKOFF_STEPS: [u64; 7] = [5, 10, 20, 40, 80, 160, 300];

// ── Funding reset UTC hours ───────────────────────────────────────────────────
const FUNDING_RESET_HOURS: [u32; 3] = [0, 8, 16];

// ── Funding risk thresholds ───────────────────────────────────────────────────
const FUNDING_HIGH_THRESHOLD:   f64 = 0.04;  // 0.04% funding rate is extreme
const FUNDING_MEDIUM_THRESHOLD: f64 = 0.02;
const FUNDING_PAUSE_MINUTES:    i64 = 30;    // pause window around reset

// ─────────────────────────────────────────────────────────────────────────────
// Raw Bybit message shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct BybitEnvelope {
    topic:  Option<String>,
    data:   Option<Value>,
    #[serde(rename = "type")]
    msg_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct InstrumentInfoData {
    symbol:      Option<String>,
    #[serde(rename = "fundingRate")]
    funding_rate: Option<String>,
    #[serde(rename = "nextFundingTime")]
    next_funding_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TickerData {
    symbol:           Option<String>,
    #[serde(rename = "openInterestValue")]
    open_interest_value: Option<String>,
    #[serde(rename = "markPrice")]
    mark_price:       Option<String>,
}

#[derive(Debug, Deserialize)]
struct LiquidationData {
    symbol: Option<String>,
    side:   Option<String>,
    size:   Option<String>,
    price:  Option<String>,
    #[serde(rename = "updatedTime")]
    updated_time: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Funding timing calculation
// ─────────────────────────────────────────────────────────────────────────────

/// Returns minutes until next Bybit funding reset (00:00, 08:00, 16:00 UTC).
fn minutes_until_next_reset() -> i64 {
    let now = Utc::now();
    let now_minutes = (now.hour() as i64) * 60 + (now.minute() as i64);

    // Convert reset hours to minutes
    let mut min_diff = i64::MAX;
    for reset_hour in &FUNDING_RESET_HOURS {
        let reset_minutes = (*reset_hour as i64) * 60;

        // How many minutes from now until this reset?
        let diff = if reset_minutes >= now_minutes {
            reset_minutes - now_minutes
        } else {
            // Next day
            1440 - now_minutes + reset_minutes
        };

        if diff < min_diff {
            min_diff = diff;
        }
    }

    // Edge case: exactly at reset time
    if min_diff == 1440 { 0 } else { min_diff }
}

/// Classify funding risk based on rate magnitude and time to reset.
fn classify_funding_risk(funding_rate_abs: f64, mins_to_reset: i64) -> &'static str {
    // Near reset window (±30 min) AND extreme funding = high risk
    if mins_to_reset <= FUNDING_PAUSE_MINUTES && funding_rate_abs > FUNDING_HIGH_THRESHOLD {
        return "high";
    }
    // Extreme funding rate regardless of timing
    if funding_rate_abs > FUNDING_HIGH_THRESHOLD {
        return "high";
    }
    // Moderate funding near reset
    if mins_to_reset <= FUNDING_PAUSE_MINUTES && funding_rate_abs > FUNDING_MEDIUM_THRESHOLD {
        return "medium";
    }
    if funding_rate_abs > FUNDING_MEDIUM_THRESHOLD {
        return "medium";
    }
    "low"
}

// ─────────────────────────────────────────────────────────────────────────────
// Redis helper
// ─────────────────────────────────────────────────────────────────────────────

async fn get_redis(redis_url: &str) -> Option<redis::aio::MultiplexedConnection> {
    let client = redis::Client::open(redis_url).ok()?;
    client.get_multiplexed_tokio_connection().await.ok()
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    let symbols: Vec<String> = cfg.general.symbols.clone();
    let redis_url = cfg.general.redis_url.clone();

    // Build subscription topics
    // Bybit V5 public linear streams
    let mut topics: Vec<String> = Vec::new();

    for sym in &symbols {
        topics.push(format!("tickers.{}", sym));
        // instrumentInfo provides funding rate updates
        topics.push(format!("liquidation.{}", sym));
    }
    // Instrument info (funding) — one subscription covers all
    // Bybit V5: subscribe to "instrument_info.100ms.{SYMBOL}"
    for sym in &symbols {
        topics.push(format!("instrument_info.100ms.{}", sym));
    }

    let url = cfg.websocket.bybit_ws.clone();
    let mut backoff_idx = 0usize;

    info!(url = %url, topics = ?topics, "Bybit WS connecting");

    loop {
        match connect_async(&url).await {
            Ok((ws_stream, _)) => {
                info!("Bybit WS connected");
                backoff_idx = 0;

                let (mut sink, mut source) = ws_stream.split();

                // Send subscription message
                let sub_msg = json!({
                    "op": "subscribe",
                    "args": topics,
                });
                if let Err(e) = sink.send(Message::Text(sub_msg.to_string())).await {
                    error!(error = %e, "Bybit WS subscribe failed");
                    // fall through to reconnect
                } else {
                    info!("Bybit WS subscribed to {} topics", topics.len());

                    // Get Redis connection for publishing funding data
                    let mut redis_conn = get_redis(&redis_url).await;

                    // Heartbeat ping every 20s to keep connection alive
                    let ping_interval = Duration::from_secs(20);
                    let mut last_ping = tokio::time::Instant::now();

                    loop {
                        let timeout = tokio::time::sleep(Duration::from_millis(100));
                        tokio::select! {
                            msg_opt = source.next() => {
                                match msg_opt {
                                    Some(Ok(Message::Text(text))) => {
                                        process_bybit_message(
                                            &text,
                                            &tx,
                                            redis_conn.as_mut(),
                                        ).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        debug!("Bybit WS pong received");
                                    }
                                    Some(Ok(Message::Close(f))) => {
                                        warn!(frame = ?f, "Bybit WS close frame");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        error!(error = %e, "Bybit WS error");
                                        break;
                                    }
                                    None => {
                                        warn!("Bybit WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                            _ = timeout => {
                                // Check if we need to send a ping
                                if last_ping.elapsed() >= ping_interval {
                                    let ping = json!({"op": "ping"});
                                    if sink.send(Message::Text(ping.to_string())).await.is_err() {
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
                            }
                        }
                    }
                }

                warn!("Bybit WS disconnected — will reconnect");
            }
            Err(e) => {
                error!(error = %e, "Bybit WS connection failed");
            }
        }

        // Exponential backoff
        let delay = BACKOFF_STEPS[backoff_idx];
        warn!(delay_s = delay, "Bybit WS reconnecting after backoff");
        tokio::time::sleep(Duration::from_secs(delay)).await;
        if backoff_idx < BACKOFF_STEPS.len() - 1 {
            backoff_idx += 1;
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Message dispatcher
// ─────────────────────────────────────────────────────────────────────────────

async fn process_bybit_message(
    text: &str,
    tx: &broadcast::Sender<Value>,
    redis_conn: Option<&mut redis::aio::MultiplexedConnection>,
) {
    let envelope: BybitEnvelope = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            debug!(error = %e, raw = %text, "Failed to parse Bybit message");
            return;
        }
    };

    let topic = match envelope.topic.as_deref() {
        Some(t) => t.to_string(),
        None    => return, // subscription ack or ping/pong
    };

    let data = match &envelope.data {
        Some(d) => d.clone(),
        None    => return,
    };

    if topic.starts_with("instrument_info") || topic.starts_with("tickers.") {
        handle_ticker_or_instrument(&topic, &data, tx, redis_conn).await;
    } else if topic.starts_with("liquidation.") {
        handle_liquidation(&topic, &data, tx);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Ticker / InstrumentInfo handler → funding + OI
// ─────────────────────────────────────────────────────────────────────────────

async fn handle_ticker_or_instrument(
    topic: &str,
    data: &Value,
    tx: &broadcast::Sender<Value>,
    redis_conn: Option<&mut redis::aio::MultiplexedConnection>,
) {
    // Try to parse as instrument info (has fundingRate field)
    if let Ok(info) = serde_json::from_value::<InstrumentInfoData>(data.clone()) {
        if let Some(sym) = &info.symbol {
            if let Some(rate_str) = &info.funding_rate {
                if let Ok(funding_rate) = rate_str.parse::<f64>() {
                    let mins_to_reset  = minutes_until_next_reset();
                    let risk_level     = classify_funding_risk(funding_rate.abs(), mins_to_reset);

                    debug!(
                        symbol = %sym,
                        funding_rate,
                        mins_to_reset,
                        risk_level,
                        "Funding update"
                    );

                    // Publish to broadcast channel
                    let event = json!({
                        "event_type":          "funding_update",
                        "symbol":              sym,
                        "funding_rate":        funding_rate,
                        "next_reset_in_min":   mins_to_reset,
                        "risk_level":          risk_level,
                    });
                    let _ = tx.send(event);

                    // Publish hermes:funding_timing:{SYMBOL} to Redis
                    if let Some(conn) = redis_conn {
                        let key = format!("hermes:funding_timing:{}", sym.to_lowercase());
                        let _: Result<(), _> = conn.hset_multiple(&key, &[
                            ("funding_rate",          funding_rate.to_string()),
                            ("next_reset_in_minutes", mins_to_reset.to_string()),
                            ("risk_level",            risk_level.to_string()),
                        ]).await;
                        let _: Result<i64, _> = conn.expire::<_, i64>(&key, 600).await;

                        // Also update the global hermes:funding_timing hash
                        let global_key = "hermes:funding_timing";
                        let _: Result<(), _> = conn.hset_multiple(global_key, &[
                            (format!("{}_rate", sym.to_lowercase()),      funding_rate.to_string()),
                            (format!("{}_reset_min", sym.to_lowercase()), mins_to_reset.to_string()),
                            (format!("{}_risk", sym.to_lowercase()),      risk_level.to_string()),
                        ]).await;
                        let _: Result<i64, _> = conn.expire::<_, i64>(global_key, 600).await;

                        // Alert on high risk
                        if risk_level == "high" {
                            let alert = json!({
                                "alert_type": "FUNDING_RESET_IMMINENT",
                                "symbol":     sym,
                                "funding_rate": funding_rate,
                                "mins_to_reset": mins_to_reset,
                                "severity": "high",
                            });
                            let _: Result<(), _> = conn.xadd_maxlen(
                                "hermes:alerts",
                                redis::streams::StreamMaxlen::Approx(500),
                                "*",
                                &[("data", alert.to_string())],
                            ).await;
                            warn!(symbol = %sym, mins_to_reset, "FUNDING_RESET_IMMINENT alert published");
                        }
                    }
                }
            }
        }
    }

    // Try to parse as ticker (has openInterestValue)
    if let Ok(ticker) = serde_json::from_value::<TickerData>(data.clone()) {
        if let Some(sym) = &ticker.symbol {
            let oi = ticker.open_interest_value
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);

            let mark = ticker.mark_price
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);

            let event = json!({
                "event_type":         "oi_update",
                "symbol":             sym,
                "open_interest_usd":  oi,
                "mark_price":         mark,
            });
            let _ = tx.send(event);
        }
    }

    let _ = topic; // suppress unused warning
}

// ─────────────────────────────────────────────────────────────────────────────
// Liquidation handler
// ─────────────────────────────────────────────────────────────────────────────

fn handle_liquidation(
    topic: &str,
    data: &Value,
    tx: &broadcast::Sender<Value>,
) {
    let liq: LiquidationData = match serde_json::from_value(data.clone()) {
        Ok(v)  => v,
        Err(e) => {
            warn!(error = %e, topic, "Failed to parse liquidation");
            return;
        }
    };

    let size: f64  = liq.size.as_deref().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let price: f64 = liq.price.as_deref().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let size_usd   = size * price;

    let event = json!({
        "event_type": "liquidation",
        "symbol":     liq.symbol,
        "side":       liq.side,
        "size":       size,
        "price":      price,
        "size_usd":   size_usd,
        "ts":         liq.updated_time,
    });
    let _ = tx.send(event);

    debug!(symbol = ?liq.symbol, size_usd, "Liquidation event");
}
