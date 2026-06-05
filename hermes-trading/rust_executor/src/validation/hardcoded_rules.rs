//! Hardcoded rules check — consulta hermes:hardcoded_rules (aprovadas no DB).
//!
//! Lê regras do Redis (publicadas pelo orchestrator/hardcoded_rules_engine.py).
//! Bloqueia se alguma regra ativa aplicável retornar "block".
//!
//! Campos hermes:hardcoded_rules:{rule_id}:
//!   rule_type   — "session_block" | "regime_block" | "size_limit"
//!   condition   — JSON string com condições
//!   action      — "block" | "reduce_size" | "warn"
//!   active      — "true" | "false"

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

pub async fn check_async(cfg: &Config, symbol: &str, regime: &str) -> bool {
    let Ok(client) = redis::Client::open(cfg.redis_url.as_str()) else { return true };
    let Ok(mut conn) = client.get_multiplexed_tokio_connection().await else { return true };

    // Get list of active rule IDs
    let rule_ids: Vec<String> = conn
        .smembers::<_, Vec<String>>("hermes:hardcoded_rules:active")
        .await
        .unwrap_or_default();

    for rule_id in &rule_ids {
        let key = format!("hermes:hardcoded_rules:{}", rule_id);

        let action: Option<String> = conn.hget(&key, "action").await.unwrap_or(None);
        let active: Option<String> = conn.hget(&key, "active").await.unwrap_or(None);
        let applies_to: Option<String> = conn.hget(&key, "symbol").await.unwrap_or(None);
        let regime_cond: Option<String> = conn.hget(&key, "regime").await.unwrap_or(None);

        if active.as_deref() != Some("true") { continue; }
        if let Some(s) = applies_to { if !s.is_empty() && s != symbol { continue; } }
        if let Some(r) = regime_cond { if !r.is_empty() && r != regime { continue; } }

        if action.as_deref() == Some("block") {
            return false;
        }
    }

    true
}

pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true) // Full check done async in order manager
}
