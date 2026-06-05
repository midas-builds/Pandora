//! Macro Data Oracle — Loop 1h.
//!
//! Sources:
//!   Yahoo Finance HTTP  — DXY (DX-Y.NYB), SPY, ^VIX, GLD  (interval=1h, range=5d)
//!   Alternative.me      — Fear & Greed index (limit=2 → current + delta_24h)
//!   Glassnode           — NUPL, exchange_netflow_btc  (API key required)
//!   CryptoQuant         — on-chain flows                    (API key required)
//!
//! Calculates:
//!   btc_dxy_corr_4h, btc_spy_corr_4h   — Pearson on rolling 96-bar window
//!   vix_signal: "low"(<15) | "normal"(15-25) | "elevated"(25-35) | "extreme"(>35)
//!
//! Publishes:
//!   hermes:macro  (Hash, TTL 65min)

use crate::config::AppConfig;
use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ── Timing ─────────────────────────────────────────────────────────────────
const LOOP_INTERVAL_S:   u64 = 3600;   // 1 hour
const HTTP_TIMEOUT_S:    u64 = 15;
const REDIS_TTL:         i64 = 3900;   // 65 min

// ── Pearson window: 96 × 15-min bars = 4h ──────────────────────────────────
const CORR_WINDOW: usize = 96;

// ─────────────────────────────────────────────────────────────────────────────
// Yahoo Finance shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct YfChart {
    chart: YfChartInner,
}
#[derive(Debug, Deserialize)]
struct YfChartInner {
    result: Option<Vec<YfResult>>,
}
#[derive(Debug, Deserialize)]
struct YfResult {
    indicators: YfIndicators,
}
#[derive(Debug, Deserialize)]
struct YfIndicators {
    quote: Vec<YfQuote>,
}
#[derive(Debug, Deserialize)]
struct YfQuote {
    close: Vec<Option<f64>>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Fear & Greed shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct FngResponse {
    data: Vec<FngEntry>,
}
#[derive(Debug, Deserialize)]
struct FngEntry {
    value:              String,
    value_classification: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// Pearson correlation
// ─────────────────────────────────────────────────────────────────────────────

fn pearson(xs: &[f64], ys: &[f64]) -> f64 {
    let n = xs.len().min(ys.len());
    if n < 2 { return 0.0; }
    let (xs, ys) = (&xs[..n], &ys[..n]);

    let mean_x = xs.iter().sum::<f64>() / n as f64;
    let mean_y = ys.iter().sum::<f64>() / n as f64;

    let num: f64 = xs.iter().zip(ys.iter()).map(|(x, y)| (x - mean_x) * (y - mean_y)).sum();
    let den_x: f64 = xs.iter().map(|x| (x - mean_x).powi(2)).sum::<f64>().sqrt();
    let den_y: f64 = ys.iter().map(|y| (y - mean_y).powi(2)).sum::<f64>().sqrt();

    if den_x == 0.0 || den_y == 0.0 { 0.0 } else { num / (den_x * den_y) }
}

fn vix_signal(vix: f64) -> &'static str {
    if vix < 15.0 { "low" }
    else if vix < 25.0 { "normal" }
    else if vix < 35.0 { "elevated" }
    else { "extreme" }
}

// ─────────────────────────────────────────────────────────────────────────────
// Fetch Yahoo Finance close prices
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_yf_closes(
    http: &reqwest::Client,
    ticker: &str,
) -> Result<Vec<f64>> {
    // Yahoo Finance v8 chart API — public, no auth required
    let url = format!(
        "https://query1.finance.yahoo.com/v8/finance/chart/{}?interval=1h&range=5d",
        ticker
    );

    let body: YfChart = http
        .get(&url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .await
        .context("YF HTTP")?
        .json()
        .await
        .context("YF JSON")?;

    let closes = body
        .chart
        .result
        .and_then(|r| r.into_iter().next())
        .map(|r| r.indicators.quote.into_iter().next())
        .flatten()
        .map(|q| q.close.into_iter().flatten().collect::<Vec<_>>())
        .unwrap_or_default();

    Ok(closes)
}

// ─────────────────────────────────────────────────────────────────────────────
// Fetch Fear & Greed (also used by oracle_fear_greed.rs standalone)
// ─────────────────────────────────────────────────────────────────────────────

pub async fn fetch_fear_greed(http: &reqwest::Client) -> Result<(u32, String, i32)> {
    let body: FngResponse = http
        .get("https://api.alternative.me/fng/?limit=2")
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .send()
        .await
        .context("FNG HTTP")?
        .json()
        .await
        .context("FNG JSON")?;

    let current = body.data.first().context("No FNG data")?;
    let prev    = body.data.get(1);

    let value: u32 = current.value.parse().unwrap_or(50);
    let label  = current.value_classification.clone();
    let delta: i32 = prev
        .and_then(|p| p.value.parse::<i32>().ok())
        .map(|prev_val| value as i32 - prev_val)
        .unwrap_or(0);

    Ok((value, label, delta))
}

// ─────────────────────────────────────────────────────────────────────────────
// Glassnode (optional — requires API key)
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_glassnode(
    http: &reqwest::Client,
    api_key: &str,
    metric: &str,     // e.g. "indicators/nupl"
    asset: &str,      // "BTC"
) -> Result<f64> {
    let url = format!(
        "https://api.glassnode.com/v1/metrics/{}?a={}&i=24h&api_key={}",
        metric, asset, api_key
    );
    let body: Value = http
        .get(&url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .send()
        .await?
        .json()
        .await?;

    // Response is an array of {t, v} objects — last entry is most recent
    let v = body
        .as_array()
        .and_then(|a| a.last())
        .and_then(|e| e.get("v"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);

    Ok(v)
}

// ─────────────────────────────────────────────────────────────────────────────
// Redis helper
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?.get_multiplexed_tokio_connection().await.context("Redis")
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_macro_data starting — loop {}s", LOOP_INTERVAL_S);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .user_agent("Mozilla/5.0 hermes-collector/0.1")
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;

    // Rolling close price buffers for Pearson correlation
    let mut btc_closes: VecDeque<f64> = VecDeque::with_capacity(CORR_WINDOW);
    let mut dxy_closes: VecDeque<f64> = VecDeque::with_capacity(CORR_WINDOW);
    let mut spy_closes: VecDeque<f64> = VecDeque::with_capacity(CORR_WINDOW);

    let glassnode_key  = std::env::var("GLASSNODE_API_KEY").ok();

    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    // First tick fires immediately
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        // ── Yahoo Finance ──────────────────────────────────────────────────
        let btc_yf  = fetch_yf_closes(&http, "BTC-USD").await.unwrap_or_default();
        let dxy     = fetch_yf_closes(&http, "DX-Y.NYB").await.unwrap_or_default();
        let spy     = fetch_yf_closes(&http, "SPY").await.unwrap_or_default();
        let vix_vec = fetch_yf_closes(&http, "%5EVIX").await.unwrap_or_default();

        let vix_level = vix_vec.last().copied().unwrap_or(20.0);
        let vsig = vix_signal(vix_level);

        // Extend rolling buffers with latest closes
        for c in &btc_yf  { push_window(&mut btc_closes, *c, CORR_WINDOW); }
        for c in &dxy     { push_window(&mut dxy_closes, *c, CORR_WINDOW); }
        for c in &spy     { push_window(&mut spy_closes, *c, CORR_WINDOW); }

        let btc_dxy_corr = pearson(
            &btc_closes.iter().copied().collect::<Vec<_>>(),
            &dxy_closes.iter().copied().collect::<Vec<_>>(),
        );
        let btc_spy_corr = pearson(
            &btc_closes.iter().copied().collect::<Vec<_>>(),
            &spy_closes.iter().copied().collect::<Vec<_>>(),
        );

        debug!(vix = vix_level, btc_dxy_corr, btc_spy_corr, "Macro YF fetched");

        // ── Fear & Greed ───────────────────────────────────────────────────
        let (fg_value, fg_label, fg_delta) = fetch_fear_greed(&http)
            .await
            .unwrap_or((50, "neutral".into(), 0));

        // ── Glassnode (optional) ───────────────────────────────────────────
        let (nupl, exchange_netflow) = if let Some(ref key) = glassnode_key {
            let nupl = fetch_glassnode(&http, key, "indicators/nupl", "BTC")
                .await.unwrap_or(0.0);
            let netflow = fetch_glassnode(&http, key, "transactions/transfers_to_exchanges_count", "BTC")
                .await.unwrap_or(0.0);
            (nupl, netflow)
        } else {
            (0.0, 0.0)
        };

        // ── Publish hermes:macro ───────────────────────────────────────────
        let ts_ms = now_ms();
        let key   = "hermes:macro";

        let _: Result<(), _> = conn.hset_multiple(key, &[
            ("fear_greed_index",        fg_value.to_string()),
            ("fear_greed_label",        fg_label.clone()),
            ("fear_greed_delta_24h",    fg_delta.to_string()),
            ("vix_level",               vix_level.to_string()),
            ("vix_signal",              vsig.to_string()),
            ("btc_dxy_corr_4h",         btc_dxy_corr.to_string()),
            ("btc_spy_corr_4h",         btc_spy_corr.to_string()),
            ("glassnode_nupl",           nupl.to_string()),
            ("glassnode_exchange_netflow_btc", exchange_netflow.to_string()),
            ("updated_at_ms",           ts_ms.to_string()),
        ]).await;
        let _: Result<i64, _> = conn.expire::<_, i64>(key, REDIS_TTL).await;

        // ── Broadcast ─────────────────────────────────────────────────────
        let event = json!({
            "event_type":       "macro_update",
            "fear_greed_index": fg_value,
            "fear_greed_label": fg_label,
            "fear_greed_delta": fg_delta,
            "vix_level":        vix_level,
            "vix_signal":       vsig,
            "btc_dxy_corr_4h":  btc_dxy_corr,
            "btc_spy_corr_4h":  btc_spy_corr,
            "glassnode_nupl":   nupl,
            "exchange_netflow": exchange_netflow,
        });
        let _ = tx.send(event);

        info!(
            fear_greed = fg_value, vix = vix_level,
            btc_dxy = btc_dxy_corr, btc_spy = btc_spy_corr,
            "Macro data updated"
        );
    }
}

fn push_window(buf: &mut VecDeque<f64>, val: f64, cap: usize) {
    if buf.len() >= cap { buf.pop_front(); }
    buf.push_back(val);
}
