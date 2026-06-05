//! Time-based exit.
//!
//! When the timer fires, it:
//!   1. Cancels the sibling trailing_stop via CancellationToken
//!   2. Decrements open_positions in Redis
//!
//! When cancelled by trailing_stop, only the cancel branch runs —
//! trailing_stop is responsible for decrementing open_positions in that case.

use anyhow::Result;
use tracing::{info, warn};
use tokio_util::sync::CancellationToken;
use redis::AsyncCommands;

pub async fn monitor(
    symbol: String,
    order_id: String,
    max_duration_s: u64,
    cancel_token: CancellationToken,
    redis_url: String,
) -> Result<()> {
    if max_duration_s == 0 { return Ok(()); }
    info!("Time exit: {} max={}s", order_id, max_duration_s);

    tokio::select! {
        _ = cancel_token.cancelled() => {
            info!("Time exit cancelled (trailing stop triggered): {} {}", order_id, symbol);
            // NOTE: trailing_stop is responsible for decrementing open_positions
            // when it triggers the cancellation
        }
        _ = tokio::time::sleep(tokio::time::Duration::from_secs(max_duration_s)) => {
            warn!("Time exit triggered: {} {}", order_id, symbol);
            // Cancel the sibling trailing_stop
            cancel_token.cancel();
            // Decrement open positions (reuse the connection from redis_url)
            if let Err(e) = decrement_open_positions(&redis_url).await {
                warn!("Failed to decrement open_positions on time_exit: {}", e);
            }
        }
    }
    Ok(())
}

async fn decrement_open_positions(redis_url: &str) -> Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;
    let _: Result<(), _> = conn.hincr("hermes:risk_state", "open_positions", -1i64).await;
    Ok(())
}
