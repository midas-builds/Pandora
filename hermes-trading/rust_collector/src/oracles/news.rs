//! News Oracle — Loop 15 minutes.
//!
//! Fontes:
//!   CryptoPanic  — REST API com auth_token  (CRYPTOPANIC_API_KEY)
//!   CoinDesk RSS — https://www.coindesk.com/arc/outboundfeeds/rss/  (sem auth)
//!   Reddit       — r/Bitcoin/hot.json + r/CryptoCurrency/hot.json   (sem auth)
//!
//! Publica novos headlines em:
//!   hermes:news_raw  (Redis Stream, XADD, maxlen 500, TTL 2h por mensagem)
//!
//! Formato de cada entry no stream:
//!   { source, headline, url, ts_ms, symbol_mentioned }

use crate::config::AppConfig;
use anyhow::{Context, Result};
use quick_xml::events::Event;
use quick_xml::Reader;
use redis::AsyncCommands;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

const LOOP_INTERVAL_S: u64 = 900;   // 15 min
const HTTP_TIMEOUT_S:  u64 = 15;
const STREAM_MAXLEN:   usize = 500;
const DEDUP_WINDOW:    usize = 200; // keep last 200 URLs to deduplicate

const CRYPTOPANIC_BASE: &str = "https://cryptopanic.com/api/v1/posts/";
const COINDESK_RSS:      &str = "https://www.coindesk.com/arc/outboundfeeds/rss/";
const REDDIT_BTC:        &str = "https://www.reddit.com/r/Bitcoin/hot.json?limit=10";
const REDDIT_CRYPTO:     &str = "https://www.reddit.com/r/CryptoCurrency/hot.json?limit=10";

// Symbols to detect in headlines
const TRACKED_SYMBOLS: [(&str, &str); 6] = [
    ("bitcoin", "BTCUSDT"),
    ("btc",     "BTCUSDT"),
    ("ethereum","ETHUSDT"),
    ("eth",     "ETHUSDT"),
    ("solana",  "SOLUSDT"),
    ("sol",     "SOLUSDT"),
];

// ─────────────────────────────────────────────────────────────────────────────
// CryptoPanic shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct CpResponse {
    results: Vec<CpPost>,
}

#[derive(Debug, Deserialize)]
struct CpPost {
    title:      String,
    url:        Option<String>,
    #[serde(default)]
    currencies: Vec<CpCurrency>,
}

#[derive(Debug, Deserialize)]
struct CpCurrency {
    code: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// Reddit shapes
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct RedditListing {
    data: RedditListingData,
}
#[derive(Debug, Deserialize)]
struct RedditListingData {
    children: Vec<RedditChild>,
}
#[derive(Debug, Deserialize)]
struct RedditChild {
    data: RedditPost,
}
#[derive(Debug, Deserialize)]
struct RedditPost {
    title:    String,
    url:      String,
    score:    Option<i64>,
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

/// Detect which symbol is mentioned in a headline (case-insensitive).
fn detect_symbol(headline: &str) -> Option<&'static str> {
    let lower = headline.to_lowercase();
    for (kw, sym) in &TRACKED_SYMBOLS {
        if lower.contains(kw) { return Some(sym); }
    }
    None
}

/// Publish a single news item to the hermes:news_raw stream.
async fn publish_news(
    conn: &mut redis::aio::MultiplexedConnection,
    source: &str,
    headline: &str,
    url: &str,
    symbol: Option<&str>,
) {
    let entry = json!({
        "source":           source,
        "headline":         headline,
        "url":              url,
        "symbol_mentioned": symbol.unwrap_or(""),
        "ts_ms":            now_ms(),
    });

    let _: Result<(), _> = conn.xadd_maxlen(
        "hermes:news_raw",
        redis::streams::StreamMaxlen::Approx(STREAM_MAXLEN),
        "*",
        &[("data", entry.to_string())],
    ).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Source fetchers
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_cryptopanic(
    http: &reqwest::Client,
    api_key: &str,
    conn: &mut redis::aio::MultiplexedConnection,
    seen: &mut HashSet<String>,
) {
    let url = format!(
        "{}?auth_token={}&kind=news&currencies=BTC,ETH,SOL&filter=important",
        CRYPTOPANIC_BASE, api_key
    );

    match http.get(&url).timeout(Duration::from_secs(HTTP_TIMEOUT_S)).send().await {
        Ok(resp) if resp.status().is_success() => {
            match resp.json::<CpResponse>().await {
                Ok(cp) => {
                    let mut count = 0;
                    for post in &cp.results {
                        let post_url = post.url.clone().unwrap_or_default();
                        if seen.contains(&post_url) { continue; }
                        seen.insert(post_url.clone());
                        if seen.len() > DEDUP_WINDOW { seen.drain().take(50).for_each(drop); }

                        // Map CryptoPanic currency code → symbol
                        let sym = post.currencies.first()
                            .map(|c| match c.code.to_uppercase().as_str() {
                                "BTC" => Some("BTCUSDT"),
                                "ETH" => Some("ETHUSDT"),
                                "SOL" => Some("SOLUSDT"),
                                _     => None,
                            })
                            .flatten()
                            .or_else(|| detect_symbol(&post.title));

                        publish_news(conn, "cryptopanic", &post.title, &post_url, sym).await;
                        count += 1;
                    }
                    debug!(count, "CryptoPanic news published");
                }
                Err(e) => warn!(error = %e, "CryptoPanic JSON parse failed"),
            }
        }
        Ok(r) => warn!(status = %r.status(), "CryptoPanic HTTP error"),
        Err(e) => warn!(error = %e, "CryptoPanic request failed"),
    }
}

async fn fetch_coindesk_rss(
    http: &reqwest::Client,
    conn: &mut redis::aio::MultiplexedConnection,
    seen: &mut HashSet<String>,
) {
    match http.get(COINDESK_RSS)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            match resp.text().await {
                Ok(xml) => {
                    let mut reader = Reader::from_str(&xml);
                    reader.config_mut().trim_text(true);

                    let mut current_title = String::new();
                    let mut current_link  = String::new();
                    let mut in_title      = false;
                    let mut in_link       = false;
                    let mut count         = 0;

                    loop {
                        match reader.read_event() {
                            Ok(Event::Start(e)) => match e.name().as_ref() {
                                b"title" => in_title = true,
                                b"link"  => in_link  = true,
                                _        => {}
                            },
                            Ok(Event::Text(e)) => {
                                let t = e.unescape().unwrap_or_default().to_string();
                                if in_title { current_title = t.clone(); }
                                if in_link  { current_link  = t; }
                            }
                            Ok(Event::End(e)) => match e.name().as_ref() {
                                b"title" => in_title = false,
                                b"link"  => {
                                    in_link = false;
                                    if !current_title.is_empty() && !current_link.is_empty()
                                        && !seen.contains(&current_link)
                                    {
                                        seen.insert(current_link.clone());
                                        let sym = detect_symbol(&current_title);
                                        publish_news(conn, "coindesk", &current_title, &current_link, sym).await;
                                        count += 1;
                                        current_title.clear();
                                        current_link.clear();
                                    }
                                }
                                _ => {}
                            },
                            Ok(Event::Eof) => break,
                            Err(_)         => break,
                            _              => {}
                        }
                    }
                    debug!(count, "CoinDesk RSS published");
                }
                Err(e) => warn!(error = %e, "CoinDesk RSS text failed"),
            }
        }
        Ok(r) => warn!(status = %r.status(), "CoinDesk RSS HTTP error"),
        Err(e) => warn!(error = %e, "CoinDesk RSS request failed"),
    }
}

async fn fetch_reddit(
    http: &reqwest::Client,
    subreddit_url: &str,
    conn: &mut redis::aio::MultiplexedConnection,
    seen: &mut HashSet<String>,
) {
    match http.get(subreddit_url)
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .header("User-Agent", "hermes-bot/0.1")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            match resp.json::<RedditListing>().await {
                Ok(listing) => {
                    let mut count = 0;
                    for child in &listing.data.children {
                        let post = &child.data;
                        if seen.contains(&post.url) { continue; }
                        // Only posts with reasonable upvotes
                        if post.score.unwrap_or(0) < 50 { continue; }
                        seen.insert(post.url.clone());
                        let sym = detect_symbol(&post.title);
                        publish_news(conn, "reddit", &post.title, &post.url, sym).await;
                        count += 1;
                    }
                    debug!(count, subreddit = subreddit_url, "Reddit posts published");
                }
                Err(e) => warn!(error = %e, subreddit = subreddit_url, "Reddit JSON parse failed"),
            }
        }
        Ok(r) => warn!(status = %r.status(), "Reddit HTTP error"),
        Err(e) => warn!(error = %e, "Reddit request failed"),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, tx: broadcast::Sender<Value>) -> Result<()> {
    info!("oracle_news starting — loop {}s", LOOP_INTERVAL_S);

    let cp_key = std::env::var("CRYPTOPANIC_API_KEY").ok();
    if cp_key.is_none() {
        warn!("CRYPTOPANIC_API_KEY not set — CryptoPanic source disabled");
    }

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_S))
        .build()?;

    let mut conn = get_redis(&cfg.general.redis_url).await?;
    let mut seen: HashSet<String> = HashSet::new();
    let mut interval = tokio::time::interval(Duration::from_secs(LOOP_INTERVAL_S));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        // CryptoPanic (if key available)
        if let Some(ref key) = cp_key {
            fetch_cryptopanic(&http, key, &mut conn, &mut seen).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }

        // CoinDesk RSS
        fetch_coindesk_rss(&http, &mut conn, &mut seen).await;
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Reddit
        fetch_reddit(&http, REDDIT_BTC,    &mut conn, &mut seen).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        fetch_reddit(&http, REDDIT_CRYPTO, &mut conn, &mut seen).await;

        // Broadcast single summary event
        let event = json!({
            "event_type": "news_cycle_complete",
            "ts_ms":      now_ms(),
        });
        let _ = tx.send(event);

        info!("News cycle complete");
    }
}
