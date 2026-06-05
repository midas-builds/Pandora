//! Partial entry (2 tranches: 60% + 40%).

use anyhow::Result;
use tracing::info;

pub struct TrancheConfig {
    pub symbol:         String,
    pub side:           String,
    pub total_size_usd: f64,
    pub entry_price:    f64,
    pub tranche1_pct:   f64,
    pub tranche2_pct:   f64,
    pub tranche2_offset: f64,
}

pub async fn execute(cfg: &TrancheConfig) -> Result<()> {
    let size1 = cfg.total_size_usd * cfg.tranche1_pct;
    let size2 = cfg.total_size_usd * cfg.tranche2_pct;
    info!("Tranche 1: {} {} ${:.0} @ {:.2}", cfg.side, cfg.symbol, size1, cfg.entry_price);
    info!("Tranche 2: {} {} ${:.0} pending", cfg.side, cfg.symbol, size2);
    Ok(())
}
