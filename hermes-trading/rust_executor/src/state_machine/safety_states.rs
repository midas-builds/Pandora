//! Safety state machine.
//!
//! Transition rules:
//!   NORMAL   → TACTICAL   : Hermes heartbeat lost > heartbeat_timeout_s
//!   NORMAL   → FAILSAFE   : Validation pipeline hard-fail
//!   ANY      → PANIC      : Daily loss limit breached / max drawdown
//!   TACTICAL → NORMAL     : Hermes heartbeat restored + manual confirm
//!   FAILSAFE → NORMAL     : Manual operator override only
//!   PANIC    → FAILSAFE   : After positions closed, manual override

use serde::{Deserialize, Serialize};
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SafetyState {
    Normal,
    Tactical,
    Failsafe,
    Panic,
}

impl SafetyState {
    pub fn can_open_position(&self) -> bool {
        matches!(self, SafetyState::Normal | SafetyState::Tactical)
    }

    pub fn can_close_position(&self) -> bool {
        // Always allowed to close
        true
    }

    /// Automatic transition — restricted to safe state changes only.
    /// Manual overrides (Failsafe→Normal, Panic→Failsafe) MUST use
    /// `manual_override()` instead.
    pub fn transition_to(&self, next: SafetyState) -> SafetyState {
        match (self, next) {
            // PANIC is terminal until manual reset
            (SafetyState::Panic, _) => {
                warn!("State machine in PANIC — ignoring automatic transition to {:?}", next);
                *self
            }
            // Failsafe → Normal requires manual operator override
            (SafetyState::Failsafe, SafetyState::Normal) => {
                warn!("Failsafe → Normal requires manual operator override — ignoring");
                *self
            }
            // Failsafe can only go to Panic (automatically) or Normal (manually)
            (SafetyState::Failsafe, SafetyState::Panic) => {
                warn!("Safety state: Failsafe → Panic");
                next
            }
            (SafetyState::Failsafe, _) => {
                warn!("Failsafe → {:?} not allowed — ignoring", next);
                *self
            }
            // Normal transitions
            _ => {
                warn!("Safety state: {:?} → {:?}", self, next);
                next
            }
        }
    }

    /// Manual operator override — allows restricted transitions.
    /// Should only be called from an authenticated operator command (e.g., Telegram).
    pub fn manual_override(&self, next: SafetyState) -> SafetyState {
        match (self, next) {
            (SafetyState::Failsafe, SafetyState::Normal) => {
                warn!("Manual override: Failsafe → Normal");
                next
            }
            (SafetyState::Panic, SafetyState::Failsafe) => {
                warn!("Manual override: Panic → Failsafe");
                next
            }
            _ => {
                warn!("Manual override {:?} → {:?} — delegating to normal transition", self, next);
                self.transition_to(next)
            }
        }
    }
}
