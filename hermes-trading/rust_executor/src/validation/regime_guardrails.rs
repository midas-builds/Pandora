//! Regime guardrails — lê hermes:regime_guardrails e verifica regime atual.
//!
//! Regimes que bloqueiam trades:
//!   CRISIS   — sempre bloqueia
//!   VOLATILE — bloqueia se confidence < 0.75 (tratado no pipeline)
//!
//! Regimes que permitem trades:
//!   TRENDING, RANGING, CHOPPY, RANGING_LOW_VOL, TRENDING_STRONG — permitem com guardrails
//!   RANGING_HIGH_VOL — tamanho reduzido (tratado pelo size_modifier de sessão)

use crate::config::Config;
use anyhow::Result;
use redis::AsyncCommands;

pub async fn check_async(cfg: &Config) -> Result<String> {
    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    let regime: Option<String> = conn
        .hget("hermes:regime_guardrails", "regime")
        .await
        .unwrap_or(None);

    Ok(regime.unwrap_or_else(|| "NORMAL".to_string()))
}

pub fn check(_cfg: &Config) -> Result<bool> {
    Ok(true)
}
