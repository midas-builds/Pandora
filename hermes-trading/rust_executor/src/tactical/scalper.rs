//! Tactical Scalper — modo tático quando Hermes está offline.
//!
//! Ativado quando SafetyState == Tactical.
//! Usa regras simples baseadas em microestrutura sem LLM:
//!
//!   Condições de entrada (long):
//!     VPIN < 0.35 E aggressor_ratio > 0.65 E movement_energy > 0.6 E session != asian_pre
//!
//!   Condições de entrada (short):
//!     VPIN < 0.35 E aggressor_ratio < 0.35 E movement_energy > 0.6 E session != asian_pre
//!
//!   Tamanho: 50% do max_position_usd
//!   Sem entrada se pause_active == true
//!
//! Loop a cada 30s. Publica sinais direto em mpsc channel para order manager.

use crate::config::Config;
use crate::state_machine::safety_states::SafetyState;
use anyhow::Result;
use redis::AsyncCommands;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, warn};

const CHECK_INTERVAL_S: u64 = 30;
const TACTICAL_SIZE_PCT: f64 = 0.50; // 50% of max_position_usd

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub async fn run(
    cfg:   Config,
    state: Arc<RwLock<SafetyState>>,
    tx:    mpsc::Sender<crate::order::manager::TradeSignal>,
) -> Result<()> {
    info!("Tactical scalper starting");

    let client = redis::Client::open(cfg.redis_url.as_str())?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;

    let mut interval = tokio::time::interval(Duration::from_secs(CHECK_INTERVAL_S));

    loop {
        interval.tick().await;

        // Only active in Tactical mode
        let st = *state.read().await;
        if st != SafetyState::Tactical {
            debug!("Tactical scalper idle (state={:?})", st);
            continue;
        }

        // Check pause
        let pause: Option<String> = conn
            .hget("hermes:session_state", "pause_active")
            .await.unwrap_or(None);
        if pause.as_deref() == Some("true") {
            debug!("Tactical scalper: pause active — skipping");
            continue;
        }

        let session: String = conn
            .hget::<_, _, Option<String>>("hermes:session_state", "session_state")
            .await.unwrap_or(None)
            .unwrap_or_else(|| "unknown".into());

        if session == "asian_pre" || session == "asian" {
            debug!("Tactical scalper: low-liquidity session {} — skipping", session);
            continue;
        }

        // Check each symbol
        for sym in &cfg.symbols {
            let sym_lc = sym.to_lowercase();
            let micro_key = format!("hermes:microstructure:{}", sym_lc);

            let fields: Vec<(String, String)> = conn
                .hgetall::<_, Vec<(String, String)>>(&micro_key)
                .await
                .unwrap_or_default();

            let get = |k: &str, d: f64| -> f64 {
                fields.iter().find(|(key, _)| key == k)
                    .and_then(|(_, v)| v.parse().ok())
                    .unwrap_or(d)
            };

            let vpin       = get("vpin", 0.5);
            let aggressor  = get("buy_sell_aggressor_ratio", 0.5);
            let energy     = get("movement_energy", 0.5);

            if vpin >= 0.35 || energy < 0.6 { continue; } // Conditions not met

            let size_usd = cfg.max_position_usd * TACTICAL_SIZE_PCT;

            let signal = if aggressor > 0.65 {
                // Long
                info!(symbol = %sym, vpin, aggressor, energy, "Tactical LONG signal");
                Some(crate::order::manager::TradeSignal {
                    symbol:           sym.clone(),
                    side:             "BUY".to_string(),
                    size_usd,
                    confidence:       0.60, // fixed tactical confidence
                    ml_signal_age_ms: 0,
                    entry_id:         format!("tactical-{}", now_ms()),
                })
            } else if aggressor < 0.35 {
                // Short
                info!(symbol = %sym, vpin, aggressor, energy, "Tactical SHORT signal");
                Some(crate::order::manager::TradeSignal {
                    symbol:           sym.clone(),
                    side:             "SELL".to_string(),
                    size_usd,
                    confidence:       0.60,
                    ml_signal_age_ms: 0,
                    entry_id:         format!("tactical-{}", now_ms()),
                })
            } else {
                None
            };

            if let Some(sig) = signal {
                if tx.send(sig).await.is_err() {
                    warn!("Tactical scalper: order manager channel closed");
                    return Ok(());
                }
            }
        }
    }
}
