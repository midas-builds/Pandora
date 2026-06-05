//! Session State — determina sessão de mercado atual e janelas de pausa.
//!
//! Sessões (UTC):
//!   00-08  asian            conf_modifier=-0.05, size_modifier(BTC/ETH)=1.0, size_modifier(SOL)=0.7
//!   08-10  london_open      (trending favorito)
//!   10-13  london           normal
//!   13-17  london_ny_overlap (melhor janela — conf_modifier=+0.05)
//!   17-19  ny_book_close    size_modifier=0.7
//!   19-21  ny_post          conf_modifier=-0.02
//!   21-24  asian_pre        conf_modifier=-0.03
//!
//! Pausas totais (pause_active = true → bloquear trades):
//!   1. Funding reset ±30min SE funding_rate > 0.04%
//!   2. Domingo 21:00-23:30 UTC
//!   3. economic_calendar.current_risk_level == "high"
//!
//! Publica:
//!   hermes:session_state  (Hash, TTL 90s)  a cada 60s
//!   hermes:microstructure:{sym}  (campo session_state)  a cada 5s
//!
//! A cada 5s também publica o hash COMPLETO hermes:microstructure:{sym}
//! com TODOS os campos (vpin, aggressor, book_delta, absorption, micro_slope,
//! movement_energy, conflict_score, updated_at_ms) para garantir o TTL.

use crate::config::AppConfig;
use anyhow::Result;
use chrono::{Datelike, Timelike, Utc, Weekday};
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{debug, info};

const SESSION_PUBLISH_S:  u64 = 60;   // hermes:session_state
const MICRO_PUBLISH_S:    u64 = 5;    // hermes:microstructure full refresh
const SESSION_TTL:        i64 = 90;
const MICRO_TTL:          i64 = 10;

// ─────────────────────────────────────────────────────────────────────────────
// Session definitions
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
struct SessionInfo {
    name:           &'static str,
    conf_modifier:  f64,
    size_modifier:  f64,  // for BTC/ETH
    sol_modifier:   f64,  // override for SOL
    is_overlap:     bool,
}

fn classify_session(hour_utc: u32) -> SessionInfo {
    match hour_utc {
        0..=7  => SessionInfo { name: "asian",            conf_modifier: -0.05, size_modifier: 1.0, sol_modifier: 0.7,  is_overlap: false },
        8..=9  => SessionInfo { name: "london_open",      conf_modifier:  0.0,  size_modifier: 1.0, sol_modifier: 1.0,  is_overlap: false },
        10..=12 => SessionInfo { name: "london",          conf_modifier:  0.0,  size_modifier: 1.0, sol_modifier: 1.0,  is_overlap: false },
        13..=16 => SessionInfo { name: "london_ny_overlap",conf_modifier: 0.05, size_modifier: 1.0, sol_modifier: 1.0,  is_overlap: true  },
        17..=18 => SessionInfo { name: "ny_book_close",   conf_modifier:  0.0,  size_modifier: 0.7, sol_modifier: 0.7,  is_overlap: false },
        19..=20 => SessionInfo { name: "ny_post",         conf_modifier: -0.02, size_modifier: 1.0, sol_modifier: 1.0,  is_overlap: false },
        _       => SessionInfo { name: "asian_pre",       conf_modifier: -0.03, size_modifier: 1.0, sol_modifier: 0.7,  is_overlap: false },
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Pause detection
// ─────────────────────────────────────────────────────────────────────────────

/// Returns (pause_active, pause_reason) based on Redis state.
async fn check_pauses(
    conn: &mut redis::aio::MultiplexedConnection,
    now: &chrono::DateTime<Utc>,
) -> (bool, String) {
    // ── Pause 1: Sunday low-liquidity window ───────────────────────────────
    if now.weekday() == Weekday::Sun {
        let h = now.hour();
        let m = now.minute();
        let total_min = h * 60 + m;
        if total_min >= 21 * 60 && total_min <= 23 * 60 + 30 {
            return (true, "sunday_low_liquidity".into());
        }
    }

    // ── Pause 2: Economic calendar HIGH risk ───────────────────────────────
    let cal_risk: String = conn
        .hget::<_, _, Option<String>>("hermes:economic_calendar", "current_risk_level")
        .await.ok().flatten().unwrap_or_else(|| "normal".into());

    if cal_risk == "high" {
        return (true, "economic_event_high_impact".into());
    }

    // ── Pause 3: Funding reset ±30min with extreme rate ────────────────────
    // Check each symbol
    let funding_key = "hermes:funding_timing";
    for prefix in &["btcusdt", "ethusdt", "solusdt"] {
        let rate_str: Option<String> = conn
            .hget(funding_key, format!("{}_rate", prefix))
            .await.ok().flatten();
        let mins_str: Option<String> = conn
            .hget(funding_key, format!("{}_reset_min", prefix))
            .await.ok().flatten();

        if let (Some(rate_s), Some(mins_s)) = (rate_str, mins_str) {
            let rate: f64 = rate_s.parse().unwrap_or(0.0);
            let mins: i64 = mins_s.parse().unwrap_or(999);
            if rate.abs() > 0.04 && mins <= 30 {
                return (true, format!("funding_reset_imminent_{}", prefix));
            }
        }
    }

    (false, String::new())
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

async fn read_micro_field(
    conn: &mut redis::aio::MultiplexedConnection,
    key: &str,
    field: &str,
    default: &str,
) -> String {
    conn.hget::<_, _, Option<String>>(key, field)
        .await.ok().flatten()
        .unwrap_or_else(|| default.to_string())
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: AppConfig, mut _rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("session_state starting");

    let mut conn    = get_redis(&cfg.general.redis_url).await?;
    let symbols     = cfg.general.symbols.clone();

    // Two independent intervals
    let mut session_interval = tokio::time::interval(Duration::from_secs(SESSION_PUBLISH_S));
    let mut micro_interval   = tokio::time::interval(Duration::from_secs(MICRO_PUBLISH_S));

    // Keep last known session/pause for micro publishes
    let mut last_session_name    = "unknown".to_string();
    let mut last_pause_active    = false;
    let mut last_pause_reason    = String::new();
    let mut last_conf_modifier   = 0.0_f64;
    let mut last_size_modifier   = 1.0_f64;

    loop {
        tokio::select! {
            // ── Session state publish (every 60s) ─────────────────────────
            _ = session_interval.tick() => {
                let now      = Utc::now();
                let hour_utc = now.hour();
                let session  = classify_session(hour_utc);
                let (pause_active, pause_reason) = check_pauses(&mut conn, &now).await;

                // Minutes until next funding reset (from any symbol — use BTC)
                let next_reset: i64 = conn
                    .hget::<_, _, Option<String>>("hermes:funding_timing", "btcusdt_reset_min")
                    .await.ok().flatten()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(999);

                let ts_ms = now_ms();
                last_session_name  = session.name.to_string();
                last_pause_active  = pause_active;
                last_pause_reason  = pause_reason.clone();
                last_conf_modifier = session.conf_modifier;
                last_size_modifier = session.size_modifier;

                let sess_val = json!({
                    "session_state":          session.name,
                    "conf_modifier":          session.conf_modifier,
                    "size_modifier":          session.size_modifier,
                    "sol_size_modifier":      session.sol_modifier,
                    "is_overlap":             session.is_overlap,
                    "pause_active":           pause_active,
                    "pause_reason":           pause_reason,
                    "next_funding_reset_min": next_reset,
                    "updated_at_ms":          ts_ms,
                });

                let key = "hermes:session_state";
                let _: Result<(), _> = conn.hset_multiple(key, &[
                    ("session_state",          session.name.to_string()),
                    ("conf_modifier",          session.conf_modifier.to_string()),
                    ("size_modifier",          session.size_modifier.to_string()),
                    ("sol_size_modifier",      session.sol_modifier.to_string()),
                    ("is_overlap",             session.is_overlap.to_string()),
                    ("pause_active",           pause_active.to_string()),
                    ("pause_reason",           pause_reason.clone()),
                    ("next_funding_reset_min", next_reset.to_string()),
                    ("updated_at_ms",          ts_ms.to_string()),
                ]).await;
                let _: Result<i64, _> = conn.expire::<_, i64>(key, SESSION_TTL).await;

                info!(
                    session = session.name,
                    pause   = pause_active,
                    reason  = %pause_reason,
                    "Session state published"
                );

                // Broadcast internal event (consumed by alerts/degradation)
                // Use the tx if needed — here we just log
                debug!(state = ?sess_val, "Session state update");
            }

            // ── Full microstructure hash refresh (every 5s) ───────────────
            _ = micro_interval.tick() => {
                let ts_ms = now_ms();

                for sym in &symbols {
                    let sym_lc = sym.to_lowercase();
                    let key    = format!("hermes:microstructure:{}", sym_lc);

                    // Read all existing fields to merge
                    let vpin     = read_micro_field(&mut conn, &key, "vpin",                     "0.5").await;
                    let aggr     = read_micro_field(&mut conn, &key, "buy_sell_aggressor_ratio",  "0.5").await;
                    let bk_vel   = read_micro_field(&mut conn, &key, "book_delta_velocity",       "0.0").await;
                    let abs_sc   = read_micro_field(&mut conn, &key, "absorption_score",           "0.0").await;
                    let micro_sl = read_micro_field(&mut conn, &key, "micro_slope",               "0.0").await;
                    let mv_nrg   = read_micro_field(&mut conn, &key, "movement_energy",            "0.5").await;
                    let conf_sc  = read_micro_field(&mut conn, &key, "conflict_score",             "0.0").await;
                    let conv_ix  = read_micro_field(&mut conn, &key, "conviction_index",           "0.25").await;

                    // Publish full hash with TTL refresh — this is the canonical publish
                    let _: Result<(), _> = conn.hset_multiple(&key, &[
                        ("vpin",                    vpin),
                        ("buy_sell_aggressor_ratio", aggr),
                        ("book_delta_velocity",      bk_vel),
                        ("absorption_score",         abs_sc),
                        ("micro_slope",              micro_sl),
                        ("movement_energy",          mv_nrg),
                        ("conflict_score",           conf_sc),
                        ("conviction_index",         conv_ix),
                        ("session_state",            last_session_name.clone()),
                        ("pause_active",             last_pause_active.to_string()),
                        ("conf_modifier",            last_conf_modifier.to_string()),
                        ("size_modifier",            last_size_modifier.to_string()),
                        ("updated_at_ms",            ts_ms.to_string()),
                    ]).await;
                    let _: Result<i64, _> = conn.expire::<_, i64>(&key, MICRO_TTL).await;

                    // Also publish to stream for TimescaleDB writer
                    let stream_entry = json!({
                        "symbol":                  sym,
                        "vpin":                    read_micro_field(&mut conn, &key, "vpin", "0.5").await.parse::<f64>().unwrap_or(0.5),
                        "buy_sell_aggressor_ratio": read_micro_field(&mut conn, &key, "buy_sell_aggressor_ratio", "0.5").await.parse::<f64>().unwrap_or(0.5),
                        "book_delta_velocity":     read_micro_field(&mut conn, &key, "book_delta_velocity", "0.0").await.parse::<f64>().unwrap_or(0.0),
                        "absorption_score":        read_micro_field(&mut conn, &key, "absorption_score", "0.0").await.parse::<f64>().unwrap_or(0.0),
                        "micro_slope":             read_micro_field(&mut conn, &key, "micro_slope", "0.0").await.parse::<f64>().unwrap_or(0.0),
                        "movement_energy":         read_micro_field(&mut conn, &key, "movement_energy", "0.5").await.parse::<f64>().unwrap_or(0.5),
                        "session_state":           last_session_name.clone(),
                        "updated_at_ms":           ts_ms,
                    });

                    let _: Result<(), _> = conn.xadd_maxlen(
                        "hermes:microstructure",
                        redis::streams::StreamMaxlen::Approx(1000),
                        "*",
                        &[("data", stream_entry.to_string())],
                    ).await;

                    debug!(symbol = %sym, session = %last_session_name, "Microstructure refreshed");
                }
            }
        }
    }
}
