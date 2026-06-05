//! Shared memory reader — reads /dev/shm/hermes/hermes_state.json

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct HermesState {
    pub timestamp:       f64,
    pub symbol:          String,
    pub ml_signal:       f64,
    pub ml_confidence:   f64,
    pub conviction_idx:  f64,
    pub conflict_score:  f64,
    pub regime:          String,
    pub session_state:   String,
    pub funding_ok:      bool,
    pub calendar_ok:     bool,
}

pub fn read(path: &str) -> Result<HermesState> {
    let raw = std::fs::read_to_string(path)?;
    Ok(serde_json::from_str(&raw)?)
}
