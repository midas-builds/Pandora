//! Session check — verifica se sessão atual permite trading.
//!
//! Lê hermes:session_state e verifica:
//!   pause_active == "true"  → bloquear (domingo, funding, calendar high)

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

/// Async version used internally by order manager
pub async fn check_async(cfg: &Config) -> bool {
    let Ok(client) = redis::Client::open(cfg.redis_url.as_str()) else { return true };
    let Ok(mut conn) = client.get_multiplexed_tokio_connection().await else { return true };

    let pause: Option<String> = conn
        .hget("hermes:session_state", "pause_active")
        .await
        .unwrap_or(None);

    pause.as_deref() != Some("true")
}

pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true) // Full check done async in order manager
}
