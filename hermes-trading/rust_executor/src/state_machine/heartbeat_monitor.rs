//! Heartbeat Monitor — detecta Hermes Orchestrator offline.
//!
//! Lê hermes:heartbeat do Redis a cada CHECK_INTERVAL_S.
//! Se timestamp não atualiza em heartbeat_timeout_s → TACTICAL mode.
//! Se heartbeat volta → retorna para NORMAL.
//!
//! Campos Redis hermes:heartbeat:
//!   ts_ms        — timestamp do último ping (publicado pelo orchestrator a cada 5s)
//!   cycle_count  — número de ciclos completados
//!   status       — "ok" | "degraded"

use crate::config::Config;
use crate::state_machine::safety_states::SafetyState;
use anyhow::Result;
use redis::AsyncCommands;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

const CHECK_INTERVAL_S: u64 = 5;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub async fn run(cfg: Config, state: Arc<RwLock<SafetyState>>) -> Result<()> {
    info!("Heartbeat monitor starting (timeout={}s)", cfg.heartbeat_timeout_s);

    let timeout_ms = (cfg.heartbeat_timeout_s as i64) * 1000;
    let mut check_interval = tokio::time::interval(Duration::from_secs(CHECK_INTERVAL_S));

    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    loop {
        check_interval.tick().await;

        // Read last heartbeat timestamp from Redis
        let ts_ms: Option<i64> = conn
            .hget::<_, _, Option<String>>("hermes:heartbeat", "ts_ms")
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok());

        let elapsed_ms = now_ms() - ts_ms.unwrap_or(0);
        let mut st = state.write().await;

        match *st {
            SafetyState::Normal => {
                if ts_ms.is_none() || elapsed_ms > timeout_ms {
                    warn!(
                        elapsed_ms,
                        timeout_ms,
                        "Hermes heartbeat lost → TACTICAL mode"
                    );
                    *st = st.transition_to(SafetyState::Tactical);

                    // Publish state change to Redis for monitoring
                    let _: Result<(), _> = conn.hset_multiple("hermes:executor_state", &[
                        ("safety_state",  "tactical".to_string()),
                        ("reason",        "heartbeat_lost".to_string()),
                        ("changed_at_ms", now_ms().to_string()),
                    ]).await;
                }
            }
            SafetyState::Tactical => {
                if let Some(_ts) = ts_ms {
                    if elapsed_ms <= timeout_ms {
                        // Heartbeat restored — check if manual confirm exists
                        let manual_confirm: Option<String> = conn
                            .hget::<_, _, Option<String>>("hermes:executor_state", "manual_confirm_normal")
                            .await.ok().flatten();

                        if manual_confirm.as_deref() == Some("true") {
                            info!(elapsed_ms, "Hermes heartbeat restored + manual confirm → NORMAL mode");
                            *st = st.transition_to(SafetyState::Normal);

                            // Clear the manual confirm flag
                            let _: Result<(), _> = conn.hdel("hermes:executor_state", "manual_confirm_normal").await;

                            let _: Result<(), _> = conn.hset_multiple("hermes:executor_state", &[
                                ("safety_state",  "normal".to_string()),
                                ("reason",        "heartbeat_restored_manual_confirm".to_string()),
                                ("changed_at_ms", now_ms().to_string()),
                            ]).await;
                        } else {
                            // Heartbeat OK but waiting for manual confirmation
                            debug!(elapsed_ms,
                                "Heartbeat restored but waiting for manual_confirm_normal=true in hermes:executor_state"
                            );
                        }
                    }
                }
            }
            SafetyState::Failsafe | SafetyState::Panic => {
                // These states require manual intervention — monitor just logs
                warn!(state = ?*st, "Executor in {:?} — heartbeat monitor idle", *st);
            }
        }
    }
}
