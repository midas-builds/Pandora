//! Order Manager — recebe sinais, valida, executa ordens no Bybit.
//!
//! Fluxo:
//!   1. Recebe TradeSignal do signal::receiver via mpsc channel
//!   2. Verifica SafetyState (rejeita se Failsafe/Panic)
//!   3. Lê ValidationContext do Redis (oracle_ok, session_ok, funding_ok, etc.)
//!   4. Executa validation::pipeline::run() — 10+ checks
//!   5. Calcula tamanho ajustado por session_modifier + conf_modifier
//!   6. Executa partial_entry::execute() (2 tranches: 60% + 40%)
//!   7. Lança trailing_stop::monitor() e time_exit::monitor() em background
//!   8. Registra trade em hermes:trades_log (hash, TTL 24h) + hermes:open_positions

use crate::config::Config;
use crate::state_machine::safety_states::SafetyState;
use crate::validation::pipeline::{TradeRequest, ValidationContext};
use anyhow::Result;
use redis::AsyncCommands;
use tokio_util::sync::CancellationToken;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use tracing::{error, info, warn};
use uuid::Uuid;

// ─────────────────────────────────────────────────────────────────────────────
// TradeSignal — expanded from signal::receiver
// ─────────────────────────────────────────────────────────────────────────────

pub struct TradeSignal {
    pub symbol:            String,
    pub side:              String,
    pub size_usd:          f64,
    pub confidence:        f64,
    pub ml_signal_age_ms:  i64,
    pub entry_id:          String,   // Redis stream entry ID for tracking
}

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

async fn read_validation_context(
    conn: &mut redis::aio::MultiplexedConnection,
    cfg:  &Config,
) -> ValidationContext {
    let get_str = |fields: &Vec<(String, String)>, key: &str, default: &str| -> String {
        fields.iter().find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| default.to_string())
    };
    let get_f64 = |fields: &Vec<(String, String)>, key: &str, default: f64| -> f64 {
        fields.iter().find(|(k, _)| k == key)
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or(default)
    };
    let get_bool = |fields: &Vec<(String, String)>, key: &str| -> bool {
        fields.iter().find(|(k, _)| k == key)
            .map(|(_, v)| v == "true")
            .unwrap_or(true)
    };

    // Session state
    let sess: Vec<(String, String)> = conn
        .hgetall("hermes:session_state")
        .await.unwrap_or_default();

    // Oracle snapshot
    let oracle: Vec<(String, String)> = conn
        .hgetall("hermes:oracle_snapshot")
        .await.unwrap_or_default();

    // System health
    let health: Vec<(String, String)> = conn
        .hgetall("hermes:system_health")
        .await.unwrap_or_default();

    // Daily PnL tracker
    let pnl_str: Option<String> = conn
        .hget("hermes:risk_state", "daily_pnl_usd")
        .await.ok().flatten();
    let daily_pnl = pnl_str.and_then(|s| s.parse().ok()).unwrap_or(0.0);

    let drawdown_str: Option<String> = conn
        .hget("hermes:risk_state", "drawdown_pct")
        .await.ok().flatten();
    let drawdown_pct = drawdown_str.and_then(|s| s.parse().ok()).unwrap_or(0.0);

    let open_pos_str: Option<String> = conn
        .hget("hermes:risk_state", "open_positions")
        .await.ok().flatten();
    let open_positions = open_pos_str.and_then(|s| s.parse::<u32>().ok()).unwrap_or(0);

    let pause_active = get_str(&sess, "pause_active", "false") == "true";
    let regime       = conn
        .hget::<_, _, Option<String>>("hermes:regime_guardrails", "regime")
        .await.ok().flatten().unwrap_or_else(|| "NORMAL".into());

    ValidationContext {
        daily_pnl,
        drawdown_pct,
        open_positions,
        oracle_ok:      get_bool(&health, "oracle_ok"),
        session_ok:     !pause_active,
        funding_ok:     get_str(&sess, "pause_reason", "") != "funding_reset_imminent_btcusdt"
                     && get_str(&sess, "pause_reason", "") != "funding_reset_imminent_ethusdt"
                     && get_str(&sess, "pause_reason", "") != "funding_reset_imminent_solusdt",
        calendar_ok:    get_str(&sess, "pause_reason", "") != "economic_event_high_impact",
        regime,
        max_open_positions: cfg.max_open_positions,
        max_position_usd:   cfg.max_position_usd,
        max_daily_loss_usd: cfg.max_daily_loss_usd,
        max_drawdown_pct:   cfg.max_drawdown_pct,
        size_modifier:      get_f64(&sess, "size_modifier", 1.0),
        conf_modifier:      get_f64(&sess, "conf_modifier", 0.0),
    }
}

async fn log_trade(
    conn:   &mut redis::aio::MultiplexedConnection,
    signal: &TradeSignal,
    status: &str,
    reason: &str,
) -> String {
    let trade_id = Uuid::new_v4().to_string();
    let ts_ms    = now_ms();

    let payload = json!({
        "trade_id":   trade_id,
        "symbol":     signal.symbol,
        "side":       signal.side,
        "size_usd":   signal.size_usd,
        "confidence": signal.confidence,
        "status":     status,
        "reason":     reason,
        "ts_ms":      ts_ms,
    });

    // Log to stream for DB writer
    let _: Result<(), _> = conn.xadd_maxlen(
        "hermes:trades_log",
        redis::streams::StreamMaxlen::Approx(10_000),
        "*",
        &[("data", payload.to_string())],
    ).await;

    // Also track open positions if accepted
    if status == "EXECUTED" {
        let key = format!("hermes:open_positions:{}", trade_id);
        let _: Result<(), _> = conn.hset_multiple(&key, &[
            ("symbol",     signal.symbol.clone()),
            ("side",       signal.side.clone()),
            ("size_usd",   signal.size_usd.to_string()),
            ("opened_at",  ts_ms.to_string()),
            ("trade_id",   trade_id.clone()),
        ]).await;
        let _: Result<i64, _> = conn.expire::<_, i64>(&key, 86400).await;

        // Increment open positions counter
        let _: Result<i64, _> = conn.hincr("hermes:risk_state", "open_positions", 1).await;
    }

    trade_id
}

// ─────────────────────────────────────────────────────────────────────────────
// Main run loop
// ─────────────────────────────────────────────────────────────────────────────

pub async fn run(
    cfg:    Config,
    mut rx: mpsc::Receiver<TradeSignal>,
    state:  Arc<RwLock<SafetyState>>,
) -> Result<()> {
    info!("Order manager starting");

    let mut conn = get_redis(&cfg.redis_url).await?;

    while let Some(signal) = rx.recv().await {
        // ── 1. Safety state check ──────────────────────────────────────────
        let st = *state.read().await;
        if !st.can_open_position() {
            warn!(
                state = ?st,
                symbol = %signal.symbol,
                "Order rejected — safety state"
            );
            log_trade(&mut conn, &signal, "REJECTED", &format!("state:{:?}", st)).await;
            continue;
        }

        // ── 2. Read validation context from Redis ──────────────────────────
        let mut ctx = read_validation_context(&mut conn, &cfg).await;

        // ── 3. Apply session modifiers to size first ───────────────────────
        let adjusted_size = signal.size_usd * ctx.size_modifier;
        let adjusted_size = adjusted_size.min(ctx.max_position_usd);

        // ── 4. Build validation request (using adjusted size) ────────────
        let req = TradeRequest {
            symbol:          signal.symbol.clone(),
            side:            signal.side.clone(),
            size_usd:        adjusted_size,
            ml_signal_age_s: (signal.ml_signal_age_ms / 1000) as u64,
            confidence:      signal.confidence,
        };

        // ── 5. Validation pipeline ─────────────────────────────────────────
        match crate::validation::pipeline::run(&req, &ctx) {
            Ok(()) => {
                info!(
                    symbol = %signal.symbol,
                    side   = %signal.side,
                    size   = adjusted_size,
                    "Validation PASSED — executing"
                );
            }
            Err(e) => {
                warn!(
                    symbol = %signal.symbol,
                    reason = %e,
                    "Signal rejected by validation"
                );
                log_trade(&mut conn, &signal, "REJECTED", &e.to_string()).await;
                continue;
            }
        }

        // ── 6. Partial entry (2 tranches) ──────────────────────────────────
        let tranche = crate::order::partial_entry::TrancheConfig {
            symbol:          signal.symbol.clone(),
            side:            signal.side.clone(),
            total_size_usd:  adjusted_size,
            entry_price:     0.0, // market order — price filled by exchange
            tranche1_pct:    0.60,
            tranche2_pct:    0.40,
            tranche2_offset: 0.003, // 0.3% offset for tranche 2
        };

        if let Err(e) = crate::order::partial_entry::execute(&tranche).await {
            error!(symbol = %signal.symbol, error = %e, "Partial entry failed");
            log_trade(&mut conn, &signal, "FAILED", &e.to_string()).await;
            continue;
        }

        let trade_id = log_trade(&mut conn, &signal, "EXECUTED", "ok").await;

        // ── 7. Background monitors (trailing stop + time exit) ─────────────
        let sym   = signal.symbol.clone();

        let cancel_token = CancellationToken::new();
        let redis_url = cfg.redis_url.clone();

        tokio::spawn(crate::order::trailing_stop::monitor(
            sym.clone(),
            trade_id.clone(),
            2.0, // ATR multiplier
            cancel_token.clone(),
            redis_url.clone()
        ));

        tokio::spawn(crate::order::time_exit::monitor(
            sym,
            trade_id,
            3600, // max 1h in position
            cancel_token,
            redis_url
        ));

        // ── 8. Handle PANIC trigger (daily loss / drawdown) ────────────────
        let daily_pnl: f64 = conn
            .hget::<_, _, Option<String>>("hermes:risk_state", "daily_pnl_usd")
            .await.ok().flatten()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);

        if daily_pnl < -cfg.max_daily_loss_usd {
            let mut st_w = state.write().await;
            error!(daily_pnl, limit = cfg.max_daily_loss_usd, "Daily loss limit breached → PANIC");
            *st_w = st_w.transition_to(SafetyState::Panic);
        }
    }

    Ok(())
}
