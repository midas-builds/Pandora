//! Hermes Executor — main entry point.

mod config;
mod state_machine;
mod validation;
mod order;
mod signal;
mod tactical;
mod shadow;
mod shared_memory;
mod grpc_client;

use anyhow::Result;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    info!("Hermes Executor starting…");

    let cfg = config::Config::from_env()?;

    let state = std::sync::Arc::new(
        tokio::sync::RwLock::new(state_machine::safety_states::SafetyState::Normal)
    );

    // Signal channel: signal::receiver → order::manager
    let (sig_tx, sig_rx) = tokio::sync::mpsc::channel(256);

    // Tactical scalper uses same sig_tx channel to inject signals
    let tactical_tx = sig_tx.clone();

    // Spawn all tasks and collect their JoinHandles for monitoring
    let mut handles = Vec::new();

    handles.push(("heartbeat_monitor", tokio::spawn(
        state_machine::heartbeat_monitor::run(cfg.clone(), state.clone())
    )));
    handles.push(("signal_receiver", tokio::spawn(
        signal::receiver::run(cfg.clone(), sig_tx)
    )));
    handles.push(("grpc_client", tokio::spawn(
        grpc_client::run(cfg.clone(), state.clone())
    )));
    handles.push(("order_manager", tokio::spawn(
        order::manager::run(cfg.clone(), sig_rx, state.clone())
    )));
    handles.push(("paper_trading", tokio::spawn(
        shadow::paper_trading::run(cfg.clone())
    )));
    handles.push(("tactical_scalper", tokio::spawn(
        tactical::scalper::run(cfg.clone(), state.clone(), tactical_tx)
    )));

    info!("All {} tasks spawned — executor running", handles.len());

    // Monitor for task failures — if any critical task exits, log it as an error.
    // Also listen for Ctrl+C for graceful shutdown.
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Ctrl+C received — shutting down");
        }
        result = async {
            // Wait for ANY task to finish (they should all run forever)
            loop {
                for (name, handle) in &mut handles {
                    if handle.is_finished() {
                        // Task died unexpectedly
                        return (*name, "finished");
                    }
                }
                tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
            }
        } => {
            let (name, status) = result;
            error!(
                task = name,
                status = status,
                "CRITICAL: Task '{}' exited unexpectedly — executor may be in degraded state",
                name
            );
        }
    }

    Ok(())
}
