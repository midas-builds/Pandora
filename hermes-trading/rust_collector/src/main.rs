//! Hermes Collector — main entry point.
//!
//! Spawns all tasks with tokio::spawn. Each task has its own error handler
//! (does not crash the process). SIGTERM handler for graceful shutdown.
//! tracing_subscriber with JSON format.

mod config;
mod websocket;
mod oracles;
mod microstructure;
mod metrics;
mod economic_calendar;
mod alerts;
mod grpc_server;
mod db_writer;

use anyhow::Result;
use tokio::signal;
use tokio::sync::broadcast;
use tracing::{info, warn, error};

/// Broadcast channel capacity for internal events.
const BROADCAST_CAPACITY: usize = 4096;

#[tokio::main]
async fn main() -> Result<()> {
    // ── Tracing with JSON format ──────────────────────────────────────────
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();

    info!("═══════════════════════════════════════════════════════");
    info!("  HERMES COLLECTOR starting");
    info!("═══════════════════════════════════════════════════════");

    // ── Load config ───────────────────────────────────────────────────────
    let cfg = config::AppConfig::load()?;
    info!(
        symbols = ?cfg.general.symbols,
        grpc_port = cfg.general.grpc_port,
        "Config loaded"
    );

    // ── Broadcast channel for internal events ─────────────────────────────
    let (tx, _rx) = broadcast::channel::<serde_json::Value>(BROADCAST_CAPACITY);

    // ── Spawn all tasks ──────────────────────────────────────────────────
    // Each task has its own error boundary — a panic in one task
    // does NOT bring down the process.

    // WebSockets (Binance + Bybit)
    spawn_task("binance_ws", websocket::binance::run(cfg.clone(), tx.clone()));
    spawn_task("bybit_ws", websocket::bybit::run(cfg.clone(), tx.clone()));

    // Oracles
    spawn_task("pyth", oracles::pyth::run(cfg.clone(), tx.clone()));
    spawn_task("chainlink", oracles::chainlink::run(cfg.clone(), tx.clone()));
    spawn_task("deribit", oracles::deribit::run(cfg.clone(), tx.clone()));
    spawn_task("coinglass", oracles::coinglass::run(cfg.clone(), tx.clone()));
    spawn_task("fear_greed", oracles::fear_greed::run(cfg.clone(), tx.clone()));
    spawn_task("macro_data", oracles::macro_data::run(cfg.clone(), tx.clone()));
    spawn_task("etf_flows", oracles::etf_flows::run(cfg.clone(), tx.clone()));
    spawn_task("whale_alert", oracles::whale_alert::run(cfg.clone(), tx.clone()));
    spawn_task("news", oracles::news::run(cfg.clone(), tx.clone()));

    // Microstructure
    spawn_task("vpin", microstructure::vpin::run(cfg.clone(), tx.subscribe()));
    spawn_task("aggressor", microstructure::aggressor::run(cfg.clone(), tx.subscribe()));
    spawn_task("book_delta", microstructure::book_delta::run(cfg.clone(), tx.subscribe()));
    spawn_task("absorption", microstructure::absorption::run(cfg.clone(), tx.subscribe()));

    // Metrics
    spawn_task("conflict_score", metrics::conflict_score::run(cfg.clone(), tx.subscribe()));
    spawn_task("conviction_index", metrics::conviction_index::run(cfg.clone(), tx.subscribe()));
    spawn_task("session_state", metrics::session_state::run(cfg.clone(), tx.subscribe()));
    spawn_task("movement_energy", metrics::movement_energy::run(cfg.clone(), tx.subscribe()));

    // Economic calendar
    spawn_task("economic_calendar", economic_calendar::run(cfg.clone(), tx.clone()));

    // Alerts
    spawn_task("degradation_alerts", alerts::degradation::run(cfg.clone(), tx.subscribe()));

    // gRPC server
    spawn_task("grpc_server", grpc_server::serve(cfg.clone(), tx.subscribe()));

    // Database writer
    spawn_task("db_writer", db_writer::run(cfg.clone(), tx.subscribe()));

    info!("All {} tasks spawned", 23);

    // ── Wait for SIGTERM or SIGINT ────────────────────────────────────────
    shutdown_signal().await;
    info!("Shutdown signal received — exiting gracefully");

    Ok(())
}

/// Spawn a named task with error boundary.
fn spawn_task(name: &'static str, future: impl std::future::Future<Output = Result<()>> + Send + 'static) {
    tokio::spawn(async move {
        match future.await {
            Ok(()) => info!(task = name, "Task completed normally"),
            Err(e) => error!(task = name, error = %e, "Task failed — will NOT restart automatically"),
        }
    });
}

/// Wait for SIGTERM (systemd stop) or Ctrl+C.
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to listen for SIGTERM")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("Ctrl+C received"),
        _ = terminate => info!("SIGTERM received"),
    }
}
