//! Chainlink Oracle — Loop 30s (via ABI-encoded JSON-RPC, no alloy crate).
//!
//! Calls latestRoundData() on Chainlink AggregatorV3 contracts via raw eth_call.
//! alloy-rs is commented out in Cargo.toml (optional dep), so we use reqwest + manual
//! ABI encoding/decoding for the 0 extra-dependency approach.
//!
//! ABI encoding for latestRoundData():
//!   selector = keccak256("latestRoundData()")[0..4] = 0xfeaf968c
//!
//! Response tuple: (uint80 roundId, int256 answer, uint256 startedAt,
//!                  uint256 updatedAt, uint80 answeredInRound)
//!   answer is in 8 decimal places for USD pairs.
//!
//! Publishes:
//!   hermes:chainlink        (Hash, TTL 60s) — per-symbol price + deviation
//!   hermes:oracle_snapshot  (Hash, TTL 10s) — merged; chainlink_price + gradient
//!
//! Calculates:
//!   chainlink_dev_gradient_10m = (deviation_now - deviation_10min_ago) / 10
//!
//! Alert: if |bybit - chainlink| > chainlink_block_pct → PRICE_SANITY_FAIL

use crate::config::AppConfig;
use anyhow::{anyhow, Context, Result};
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ── Timing ─────────────────────────────────────────────────────────────────
const LOOP_INTERVAL_S:  u64 = 30;
const HTTP_TIMEOUT_S:   u64 = 10;
const REDIS_TTL_PYTH:   i64 = 60;
const REDIS_TTL_SNAP:   i64 = 10;
const GRADIENT_WINDOW:  usize = 20; // 20 samples × 30s = 10 minutes

// ── Chainlink ABI ───────────────────────────────────────────────────────────
const LATEST_ROUND_DATA_SEL: &str = "0xfeaf968c";
const CHAINLINK_DECIMALS:     i32  = 8; // USD pairs are 8 decimals

// ── Default Ethereum RPC (public) ──────────────────────────────────────────
const DEFAULT_ETH_RPC: &str = "https://eth.llamarpc.com";

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol deviation history (for gradient calculation)
// ─────────────────────────────────────────────────────────────────────────────

struct DeviationHistory {
    samples: VecDeque<f64>,    // deviation_pct over last GRADIENT_WINDOW samples
}

impl DeviationHistory {
    fn new() -> Self {
        Self { samples: VecDeque::with_capacity(GRADIENT_WINDOW + 1) }
    }

    fn push(&mut self, dev: f64) {
        if self.samples.len() >= GRADIENT_WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back(dev);
    }

    /// (dev_now - dev_10min_ago) / 10
    fn gradient_10m(&self) -> f64 {
        if self.samples.len() < 2 {
            return 0.0;
        }
        let oldest = *self.samples.front().unwrap();
        let newest = *self.samples.back().unwrap();
        (newest - oldest) / 10.0
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// ABI helpers
// ─────────────────────────────────────────────────────────────────────────────

/// Decode latestRoundData() response.
/// Returns answer as f64 scaled to USD (÷ 10^8).
fn decode_latest_round_data(hex_data: &str) -> Result<f64> {
    // Strip 0x prefix and whitespace
    let clean = hex_data.trim().trim_start_matches("0x");
    if clean.len() < 320 {
        return Err(anyhow!("Response too short: {} chars", clean.len()));
    }

    // Tuple layout (each slot 32 bytes = 64 hex chars):
    //   [0]  roundId     (uint80)
    //   [1]  answer      (int256)  ← we want this
    //   [2]  startedAt   (uint256)
    //   [3]  updatedAt   (uint256)
    //   [4]  answeredInRound (uint80)
    let answer_hex = &clean[64..128]; // slot 1

    // Parse the lower 128 bits as u128. This avoids overflow on 64-char strings
    // and easily fits any reasonable asset prices.
    let lower_128_hex = &answer_hex[32..64];
    let is_negative = answer_hex.starts_with(|c| matches!(c, '8'..='9' | 'a'..='f' | 'A'..='F'));

    let val_f64 = if is_negative {
        let raw_unsigned = u128::from_str_radix(lower_128_hex, 16)
            .context("Parse negative lower 128 of answer hex")?;
        // Subtract 2^128 to convert two's complement lower 128 bits back to signed float
        (raw_unsigned as f64) - 340282366920938463463374607431768211456.0
    } else {
        let raw_unsigned = u128::from_str_radix(lower_128_hex, 16)
            .context("Parse positive lower 128 of answer hex")?;
        raw_unsigned as f64
    };

    Ok(val_f64 * 10_f64.powi(-CHAINLINK_DECIMALS))
}

// ─────────────────────────────────────────────────────────────────────────────
// eth_call via JSON-RPC
// ─────────────────────────────────────────────────────────────────────────────

async fn eth_call_latest_round(
    http: &reqwest::Client,
    rpc_url: &str,
    contract: &str,
) -> Result<f64> {
    let payload = json!({
        "jsonrpc": "2.0",
        "method":  "eth_call",
        "params":  [
            {
                "to":   contract,
                "data": LATEST_ROUND_DATA_SEL,
            },
            "latest"
        ],
        "id": 1,
    });

    let resp: Value = http
        .post(rpc_url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .json(&payload)
        .send()
        .await
        .context("eth_call HTTP")?
        .json()
        .await
        .context("eth_call JSON")?;

    if let Some(err) = resp.get("error") {
        return Err(anyhow!("RPC error: {}", err));
    }

    let hex = resp["result"]
        .as_str()
        .ok_or_else(|| anyhow!("No result field"))?;

    decode_latest_round_data(hex)
}

// ─────────────────────────────────────────────────────────────────────────────
// Redis helpers
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    let client = redis::Client::open(url).context("Redis client")?;
    client.get_multiplexed_tokio_connection().await.context("Redis connect")
}

async fn publish_alert(
    conn: &mut redis::aio::MultiplexedConnection,
    alert_type: &str,
    symbol: &str,
    extra: serde_json::Value,
) {
    let mut alert = json!({
        "alert_type": alert_type,
        "symbol":     symbol,
        "severity":   "high",
        "ts_ms":      now_ms(),
    });
    if let Some(obj) = alert.as_object_mut() {
        if let Some(extra_obj) = extra.as_object() {
            obj.extend(extra_obj.clone());
        }
    }
    let _: Result<(), _> = conn.xadd_maxlen(
        "hermes:alerts",
        redis::streams::StreamMaxlen::Approx(500),
        "*",
        &[("data", alert.to_string())],
    ).await;
    warn!(alert_type, symbol, "Alert published");
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_chainlink starting — loop {}s", LOOP_INTERVAL_S);

    let chainlink_feeds = cfg.chainlink_feeds.clone().unwrap_or_default();
    if chainlink_feeds.is_empty() {
        warn!("No chainlink_feeds configured — oracle_chainlink idle");
        loop { tokio::time::sleep(Duration::from_secs(60)).await; }
    }

    let thresholds = cfg.thresholds.clone().unwrap_or_else(|| crate::config::Thresholds {
        chainlink_block_pct:   1.0,
        chainlink_alert_pct:   0.5,
        pyth_confidence_alert: 50.0,
        conflict_high:         0.30,
        funding_extreme:       0.04,
        funding_pause_minutes: 30,
        whale_min_usd:         1_000_000.0,
    });

    // Read ETH RPC from env or use public fallback
    let rpc_url = std::env::var("ETH_RPC_URL")
        .unwrap_or_else(|_| DEFAULT_ETH_RPC.to_string());

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()
        .context("Build HTTP client")?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    // Deviation history per feed key (e.g., "BTC_USD")
    let mut history: std::collections::HashMap<String, DeviationHistory> =
        chainlink_feeds.keys().map(|k| (k.clone(), DeviationHistory::new())).collect();

    // Map "BTC_USD" → symbol "BTCUSDT" for bybit price lookup
    let feed_to_sym: std::collections::HashMap<String, String> = chainlink_feeds
        .keys()
        .map(|k| {
            let sym = k.replace("_USD", "USDT");
            (k.clone(), sym)
        })
        .collect();

    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));

    loop {
        interval.tick().await;

        for (feed_name, contract_addr) in &chainlink_feeds {
            match eth_call_latest_round(&http, &rpc_url, contract_addr).await {
                Ok(cl_price) => {
                    let sym = feed_to_sym.get(feed_name)
                        .map(|s| s.as_str())
                        .unwrap_or(feed_name);

                    // Read bybit price from oracle snapshot for deviation calc
                    let bybit_price: Option<f64> = conn
                        .hget::<_, _, Option<String>>(
                            "hermes:oracle_snapshot",
                            format!("{}_bybit_price", sym.to_lowercase()),
                        )
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.parse().ok());

                    let deviation_pct = bybit_price.map(|bp| {
                        if bp > 0.0 { ((cl_price - bp) / bp).abs() * 100.0 } else { 0.0 }
                    }).unwrap_or(0.0);

                    // Update gradient history
                    let hist = history.entry(feed_name.clone()).or_insert_with(DeviationHistory::new);
                    hist.push(deviation_pct);
                    let gradient_10m = hist.gradient_10m();

                    let ts_ms = now_ms();

                    debug!(
                        feed = %feed_name,
                        cl_price,
                        deviation_pct,
                        gradient_10m,
                        "Chainlink price"
                    );

                    // Publish hermes:chainlink:{sym}
                    let cl_key = format!("hermes:chainlink:{}", sym.to_lowercase());
                    let _: Result<(), _> = conn.hset_multiple(&cl_key, &[
                        ("price",              cl_price.to_string()),
                        ("deviation_pct",      deviation_pct.to_string()),
                        ("gradient_10m",       gradient_10m.to_string()),
                        ("updated_at_ms",      ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&cl_key, REDIS_TTL_PYTH).await;

                    // Merge into hermes:oracle_snapshot
                    let snap_key = "hermes:oracle_snapshot";
                    let sym_lc = sym.to_lowercase();
                    let _: Result<(), _> = conn.hset_multiple(snap_key, &[
                        (format!("{}_chainlink_price", sym_lc),        cl_price.to_string()),
                        (format!("{}_chainlink_deviation_pct", sym_lc), deviation_pct.to_string()),
                        (format!("{}_chainlink_gradient_10m", sym_lc),  gradient_10m.to_string()),
                        (format!("{}_chainlink_updated_ms", sym_lc),    ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(snap_key, REDIS_TTL_SNAP).await;

                    // Broadcast internal event
                    let event = json!({
                        "event_type":          "chainlink_price",
                        "symbol":              sym,
                        "chainlink_price":     cl_price,
                        "deviation_pct":       deviation_pct,
                        "gradient_10m":        gradient_10m,
                    });
                    let _ = tx.send(event);

                    // ── Alert: PRICE_SANITY_FAIL ────────────────────────────
                    if deviation_pct > thresholds.chainlink_block_pct {
                        publish_alert(&mut conn, "PRICE_SANITY_FAIL", sym, json!({
                            "chainlink_price": cl_price,
                            "bybit_price":     bybit_price,
                            "deviation_pct":   deviation_pct,
                            "threshold_pct":   thresholds.chainlink_block_pct,
                        })).await;
                    }
                }
                Err(e) => {
                    error!(feed = %feed_name, error = %e, "Chainlink fetch failed");
                    publish_alert(
                        &mut conn,
                        "ORACLE_OFFLINE",
                        feed_name,
                        json!({ "oracle": "chainlink", "reason": e.to_string() }),
                    ).await;
                }
            }
        }
    }
}
