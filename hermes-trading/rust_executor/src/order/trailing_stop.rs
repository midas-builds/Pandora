//! Trailing stop + breakeven.
//!
//! When the trailing stop triggers, it:
//!   1. Cancels the sibling time_exit via CancellationToken
//!   2. Decrements open_positions in Redis
//!
//! TODO: Implement actual trailing stop price check logic

use anyhow::Result;
use tracing::{info, warn};
use tokio_util::sync::CancellationToken;
use redis::AsyncCommands;

pub async fn monitor(
    symbol: String,
    order_id: String,
    atr_mult: f64,
    cancel_token: CancellationToken,
    redis_url: String,
) -> Result<()> {
    info!("Trailing stop active: {} {} atr_mult={}", order_id, symbol, atr_mult);
    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("Trailing stop cancelled (exit triggered elsewhere): {} {}", order_id, symbol);
                return Ok(());
            }
            _ = tokio::time::sleep(tokio::time::Duration::from_secs(10)) => {
                // TODO: Actual trailing stop check logic would go here:
                //   1. Read current price from Redis hermes:microstructure:{sym}
                //   2. Compare against entry price + ATR-based stop level
                //   3. Update stop level if price moved favorably (trail)
                //   4. If price hits stop level:
                //        - Submit close order to exchange
                //        - cancel_token.cancel()
                //        - decrement_open_positions(&redis_url).await
                //        - return Ok(())
            }
        }
    }
}

async fn decrement_open_positions(redis_url: &str) -> Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut conn = client.get_multiplexed_tokio_connection().await
        .map_err(|e| anyhow::anyhow!(e))?;
    let _: Result<(), _> = conn.hincr("hermes:risk_state", "open_positions", -1i64).await;
    Ok(())
}
