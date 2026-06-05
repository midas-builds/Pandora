//! Validation pipeline — 15 checks do blueprint.
//!
//! Checks implementados (em ordem de prioridade):
//!   V01: Pause ativo (session_ok)
//!   V02: Pause domenica (session_ok)
//!   V03: Oracle offline
//!   V04: Price sanity (chainlink_deviation > 1%)    — via oracle_ok
//!   V05: Dead zone (session_ok)
//!   V06: Macro event < 2h (calendar_ok)
//!   V07: Funding reset < 30min (funding_ok)
//!   V08: Regime CRISIS
//!   V09: Regime VOLATILE sem Hermes (regime_ok)
//!   V10: Conflict score > 0.7
//!   V11: Max open positions
//!   V12: Size limit
//!   V13: Daily loss
//!   V14: Max drawdown
//!   V15: Stale signal (> 60s)

use anyhow::{bail, Result};
use tracing::info;

pub struct TradeRequest {
    pub symbol:          String,
    pub side:            String,
    pub size_usd:        f64,
    pub ml_signal_age_s: u64,
    pub confidence:      f64,
}

pub struct ValidationContext {
    pub daily_pnl:          f64,
    pub drawdown_pct:       f64,
    pub open_positions:     u32,
    pub oracle_ok:          bool,
    pub session_ok:         bool,
    pub funding_ok:         bool,
    pub calendar_ok:        bool,
    pub regime:             String,
    pub max_open_positions: u32,
    pub max_position_usd:   f64,
    pub max_daily_loss_usd: f64,
    pub max_drawdown_pct:   f64,
    // Session modifiers (read from hermes:session_state)
    pub size_modifier:      f64,  // 0.7 | 1.0
    pub conf_modifier:      f64,  // -0.05 .. +0.05
}

pub fn run(req: &TradeRequest, ctx: &ValidationContext) -> Result<()> {
    // ── V01/V02/V05: Session / pause checks ───────────────────────────────
    if !ctx.session_ok {
        bail!("V05: Pause ativo (dead zone, domingo, ou event_high)");
    }

    // ── V03/V04: Oracle checks ─────────────────────────────────────────────
    if !ctx.oracle_ok {
        bail!("V03: Oracle offline ou price sanity falhou");
    }

    // ── V06: Economic calendar ─────────────────────────────────────────────
    if !ctx.calendar_ok {
        bail!("V06: Macro event HIGH < 2h");
    }

    // ── V07: Funding reset ─────────────────────────────────────────────────
    if !ctx.funding_ok {
        bail!("V07: Funding reset iminente (< 30min, rate > 0.04%)");
    }

    // ── V08/V09: Regime guardrails ─────────────────────────────────────────
    // NOTE: Python regime_classifier uses lowercase names (e.g. "volatile", "systemic_risk")
    let regime_lc = ctx.regime.to_lowercase();
    if regime_lc == "systemic_risk" || regime_lc == "crisis" {
        bail!("V08: Regime {} — sem trades", ctx.regime);
    }
    if regime_lc == "volatile" && req.confidence < 0.75 {
        bail!("V09: Regime VOLATILE requer confidence >= 0.75");
    }

    // ── V10: Conflict score (confidence proxy) ─────────────────────────────
    // Applied as minimum confidence threshold with conf_modifier
    let effective_threshold = 0.55 - ctx.conf_modifier; // e.g. overlap lowers threshold to 0.50
    if req.confidence < effective_threshold {
        bail!("V10: Confidence {:.2} < threshold {:.2}", req.confidence, effective_threshold);
    }

    // ── V11: Max open positions ────────────────────────────────────────────
    if ctx.open_positions >= ctx.max_open_positions {
        bail!("V11: Max open positions ({}) reached", ctx.max_open_positions);
    }

    // ── V12: Size limit ────────────────────────────────────────────────────
    if req.size_usd > ctx.max_position_usd {
        bail!(
            "V12: Size ${:.0} > max ${:.0}",
            req.size_usd, ctx.max_position_usd
        );
    }

    // ── V13: Daily loss ────────────────────────────────────────────────────
    if ctx.daily_pnl < -ctx.max_daily_loss_usd {
        bail!(
            "V13: Daily loss ${:.0} > limit ${:.0}",
            -ctx.daily_pnl, ctx.max_daily_loss_usd
        );
    }

    // ── V14: Max drawdown ──────────────────────────────────────────────────
    if ctx.drawdown_pct > ctx.max_drawdown_pct {
        bail!(
            "V14: Drawdown {:.1}% > max {:.1}%",
            ctx.drawdown_pct, ctx.max_drawdown_pct
        );
    }

    // ── V15: Stale signal ──────────────────────────────────────────────────
    if req.ml_signal_age_s > 60 {
        bail!("V15: ML signal {}s old > 60s max", req.ml_signal_age_s);
    }

    info!(
        symbol     = %req.symbol,
        side       = %req.side,
        size_usd   = req.size_usd,
        confidence = req.confidence,
        "Validation PASSED"
    );
    Ok(())
}
