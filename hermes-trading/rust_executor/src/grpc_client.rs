//! gRPC client.

use crate::config::Config;
use crate::state_machine::safety_states::SafetyState;
use anyhow::Result;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

pub async fn run(_cfg: Config, _state: Arc<RwLock<SafetyState>>) -> Result<()> {
    info!("gRPC client starting");
    loop {
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    }
}
