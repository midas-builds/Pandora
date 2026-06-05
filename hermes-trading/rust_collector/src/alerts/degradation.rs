//! Degradation Monitor — monitora saúde do sistema e publica alertas.
//!
//! Funções:
//!   1. Escuta broadcast para eventos críticos (ORACLE_OFFLINE, PRICE_SANITY_FAIL,
//!      FUNDING_RESET_IMMINENT, ECONOMIC_EVENT_UPCOMING, CIRCUIT_BREAKER_*)
//!   2. Verifica periodicamente TTLs dos hashes Redis críticos
//!   3. Publica modo de degradação em hermes:system_health
//!   4. Republica alertas no stream hermes:alerts (maxlen 500)
//!
//! hermes:system_health campos:
//!   degraded_mode    = "true"/"false"
//!   degraded_reason  = string (última causa)
//!   oracle_ok        = "true"/"false"
//!   session_ok       = "true"/"false"
//!   microstructure_ok = "true"/"false"
//!   last_checked_ms  = timestamp

use crate::config::AppConfig as Config;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tracing::{info, warn};

const HEALTH_CHECK_S:  u64 = 30;    // hermes:system_health refresh interval
const HEALTH_TTL:      i64 = 120;   // TTL do hermes:system_health

// Keys that must be alive for the system to be healthy
const CRITICAL_KEYS: &[(&str, &str)] = &[
    ("hermes:oracle_snapshot",  "oracle_ok"),
    ("hermes:session_state",    "session_ok"),
    ("hermes:economic_calendar","calendar_ok"),
];

// Per-symbol microstructure key suffix
const MICRO_PREFIX: &str = "hermes:microstructure:";

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

async fn get_redis(url: &str) -> Result<redis::aio::MultiplexedConnection> {
    redis::Client::open(url)?
        .get_multiplexed_tokio_connection()
        .await
        .map_err(|e| anyhow::anyhow!(e))
}

/// Publish alert to hermes:alerts stream
async fn publish_alert(
    conn:   &mut redis::aio::MultiplexedConnection,
    level:  &str,
    kind:   &str,
    reason: &str,
) {
    let payload = json!({
        "level":      level,
        "alert_type": kind,
        "reason":     reason,
        "ts_ms":      now_ms(),
    });
    let _: Result<(), _> = conn.xadd_maxlen(
        "hermes:alerts",
        redis::streams::StreamMaxlen::Approx(500),
        "*",
        &[("data", payload.to_string())],
    ).await;
}

/// Check if a Redis key exists (TTL > 0 or key present)
async fn key_alive(conn: &mut redis::aio::MultiplexedConnection, key: &str) -> bool {
    let ttl: i64 = conn.ttl(key).await.unwrap_or(-2);
    // -2 = key not found, -1 = no TTL set (permanent), >=0 = has TTL
    ttl != -2
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(cfg: Config, mut rx: broadcast::Receiver<Value>) -> Result<()> {
    info!("degradation monitor starting");

    let mut conn   = get_redis(&cfg.general.redis_url).await?;
    let symbols    = cfg.general.symbols.clone();
    let mut health = tokio::time::interval(Duration::from_secs(HEALTH_CHECK_S));

    loop {
        tokio::select! {
            // ── Listen for critical broadcast events ───────────────────────
            msg = rx.recv() => {
                match msg {
                    Ok(val) => {
                        let etype = val.get("event_type").and_then(Value::as_str).unwrap_or("");
                        match etype {
                            // Forward alert events to hermes:alerts stream
                            "alert" => {
                                let level  = val["level"].as_str().unwrap_or("WARNING");
                                let kind   = val["alert_type"].as_str().unwrap_or("UNKNOWN");
                                let reason = val["reason"].as_str().unwrap_or("");
                                publish_alert(&mut conn, level, kind, reason).await;
                                warn!(level, kind, reason, "Alert forwarded to hermes:alerts");
                            }
                            // Log circuit breaker events
                            "circuit_breaker" => {
                                let sym    = val["symbol"].as_str().unwrap_or("?");
                                let reason = val["reason"].as_str().unwrap_or("");
                                publish_alert(&mut conn, "CRITICAL", "CIRCUIT_BREAKER", &format!("{}: {}", sym, reason)).await;
                            }
                            _ => {}
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("degradation monitor lagged by {} messages", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        warn!("degradation monitor: broadcast closed");
                        break;
                    }
                }
            }

            // ── Periodic health check ──────────────────────────────────────
            _ = health.tick() => {
                let ts_ms = now_ms();
                let mut degraded   = false;
                let mut reason_str = String::new();
                let mut health_fields: Vec<(String, String)> = Vec::new();

                // Check critical keys
                for (key, field) in CRITICAL_KEYS {
                    let alive = key_alive(&mut conn, key).await;
                    health_fields.push((field.to_string(), alive.to_string()));
                    if !alive {
                        degraded = true;
                        reason_str = format!("key_missing:{}", key);
                        publish_alert(
                            &mut conn, "WARNING", "KEY_EXPIRED",
                            &format!("Redis key {} not found", key)
                        ).await;
                    }
                }

                // Check microstructure for each symbol
                let mut micro_ok = true;
                for sym in &symbols {
                    let key = format!("{}{}", MICRO_PREFIX, sym.to_lowercase());
                    if !key_alive(&mut conn, &key).await {
                        micro_ok = false;
                        if reason_str.is_empty() {
                            reason_str = format!("microstructure_expired:{}", sym);
                        }
                    }
                }
                health_fields.push(("microstructure_ok".into(), micro_ok.to_string()));
                if !micro_ok { degraded = true; }

                // Set overall degraded state
                health_fields.push(("degraded_mode".into(), degraded.to_string()));
                health_fields.push(("degraded_reason".into(), reason_str.clone()));
                health_fields.push(("last_checked_ms".into(), ts_ms.to_string()));

                let pairs: Vec<(&str, &str)> = health_fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();

                let _: Result<(), _> = conn.hset_multiple("hermes:system_health", &pairs).await;
                let _: Result<i64, _> = conn.expire::<_, i64>("hermes:system_health", HEALTH_TTL).await;

                if degraded {
                    warn!(reason = %reason_str, "System DEGRADED — health check failed");
                } else {
                    info!("System health OK");
                }
            }
        }
    }

    Ok(())
}
