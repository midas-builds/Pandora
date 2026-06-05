#!/usr/bin/env python3
"""
RAG Bootstrap — pre-populates ChromaDB with ~15-30 days of simulated trades
from historical OHLCV data in TimescaleDB.

Usage:
    python3 scripts/rag_bootstrap.py --months 3 --symbols BTCUSDT ETHUSDT

Generates:
  - hermes_trade_memory: successful and failed trades with context
  - hermes_loss_autopsy: loss patterns for learning

Requires:
  - TimescaleDB with OHLCV data
  - ChromaDB running on port 8200
  - DATABASE_URL environment variable
"""

import argparse
import asyncio
import json
import uuid
import os
import math
import random
from datetime import datetime, timedelta
from typing import List, Dict, Any


async def bootstrap(months: int, symbols: List[str]):
    """Bootstrap RAG collections from historical data."""
    import chromadb
    import asyncpg

    # Connect to ChromaDB
    chroma = chromadb.HttpClient(host="localhost", port=8200)
    trade_mem = chroma.get_or_create_collection("hermes_trade_memory")
    loss_autop = chroma.get_or_create_collection("hermes_loss_autopsy")

    print(f"=== Hermes RAG Bootstrap ===")
    print(f"Months: {months}, Symbols: {symbols}")
    print(f"ChromaDB: localhost:8200")
    print(f"Collections: hermes_trade_memory, hermes_loss_autopsy")
    print()

    # Connect to TimescaleDB
    db_url = os.environ.get("DATABASE_URL", "postgresql://hermes:password@localhost:5432/hermesdb")
    db = await asyncpg.connect(db_url)

    total_trades = 0
    total_losses = 0

    for symbol in symbols:
        print(f"Processing {symbol}...")

        # Query OHLCV data for the last N months
        rows = await db.fetch(
            """
            SELECT time, open, high, low, close, volume
            FROM ohlcv
            WHERE symbol = $1 AND timeframe = '30m'
              AND time > NOW() - $2::interval
            ORDER BY time
            """,
            symbol,
            f"{months * 30} days"
        )

        if not rows:
            print(f"  ⚠ No OHLCV data found for {symbol}, skipping")
            continue

        print(f"  Found {len(rows)} candles (30m)")

        # Simulate trades from historical data
        # Process in windows of 20 candles, step by 5
        for i in range(0, len(rows) - 20, 5):
            window = rows[i:i+20]

            # Estimate regime from price action
            regime = _estimate_regime(window)

            # Simulate a trade based on this window
            trade = _simulate_trade(window, symbol)

            if trade is None:
                continue

            # Create document for RAG
            doc = f"[{regime.upper()}] Trade {trade['side']} {symbol} 30m "
            doc += "WIN" if trade["pnl_pct"] > 0 else "LOSS"
            doc += f" pnl={trade['pnl_pct']:.2f}%"

            meta = {
                "symbol": symbol,
                "regime": regime,
                "side": trade["side"],
                "pnl_pct": trade["pnl_pct"],
                "close_reason": trade["close_reason"],
                "timestamp": window[-1]["time"].isoformat()
            }

            # Add to trade memory
            trade_mem.add(
                documents=[doc],
                metadatas=[meta],
                ids=[str(uuid.uuid4())]
            )
            total_trades += 1

            # If loss, add to autopsy collection
            if trade["pnl_pct"] < 0:
                flags = _estimate_flags(window, trade)
                if flags:
                    autopsy_doc = f"[{regime.upper()}] LOSS {symbol} flags={','.join(flags)}"
                    autopsy_meta = {
                        "symbol": symbol,
                        "regime": regime,
                        "warning_flags": flags,
                        "vpin_at_entry": trade.get("vpin", 0.5),
                        "conflict_score": trade.get("conflict_score", 0.0),
                        "timestamp": meta["timestamp"]
                    }
                    loss_autop.add(
                        documents=[autopsy_doc],
                        metadatas=[autopsy_meta],
                        ids=[str(uuid.uuid4())]
                    )
                    total_losses += 1

        print(f"  ✓ {symbol} processed")

    await db.close()

    print()
    print(f"=== Bootstrap Complete ===")
    print(f"Total trades loaded: {total_trades}")
    print(f"Total loss patterns: {total_losses}")
    print(f"hermes_trade_memory: {trade_mem.count()} documents")
    print(f"hermes_loss_autopsy: {loss_autop.count()} documents")


def _estimate_regime(window: List[Dict]) -> str:
    """Estimate market regime from price action."""
    closes = [r["close"] for r in window]
    volumes = [r["volume"] for r in window]

    # Calculate price change
    price_change_pct = (closes[-1] - closes[0]) / closes[0] * 100

    # Calculate volatility (simple range-based)
    highs = [r["high"] for r in window]
    lows = [r["low"] for r in window]
    avg_range = sum((h - l) / l for h, l in zip(highs, lows)) / len(window) * 100

    # Calculate volume trend
    avg_vol = sum(volumes) / len(volumes)
    recent_vol = sum(volumes[-5:]) / 5

    # Classify regime
    if abs(price_change_pct) > 3.0:
        if price_change_pct > 0:
            return "trending_up_strong"
        else:
            return "trending_down_strong"
    elif avg_range > 2.0:
        return "ranging_high_vol"
    elif recent_vol > avg_vol * 1.5:
        return "volatile"
    elif abs(price_change_pct) < 1.0:
        return "ranging_low_vol"
    else:
        return "risk_on" if price_change_pct > 0 else "risk_off"


def _simulate_trade(window: List[Dict], symbol: str) -> Dict[str, Any]:
    """Simulate a trade from historical window."""
    # Entry at 5 candles before end
    entry_idx = -5
    entry_price = window[entry_idx]["close"]

    # Determine side based on momentum
    closes = [r["close"] for r in window[:entry_idx]]
    momentum = (closes[-1] - closes[-5]) / closes[-5]
    side = "BUY" if momentum > 0 else "SELL"

    # Look at future price action (next 5 candles)
    future_candles = window[entry_idx:]
    future_high = max(r["high"] for r in future_candles)
    future_low = min(r["low"] for r in future_candles)

    # Calculate PnL
    if side == "BUY":
        # Best case: hit the high
        best_pnl = (future_high - entry_price) / entry_price * 100
        # Worst case: hit the low
        worst_pnl = (future_low - entry_price) / entry_price * 100
    else:
        # SELL
        best_pnl = (entry_price - future_low) / entry_price * 100
        worst_pnl = (entry_price - future_high) / entry_price * 100

    # Simulate realistic outcome (not always best case)
    # 58% win rate target
    if random.random() < 0.58:
        # Win: take partial profit
        pnl = best_pnl * random.uniform(0.4, 0.8)
        close_reason = "tp_hit"
    else:
        # Loss: hit stop
        pnl = worst_pnl * random.uniform(0.5, 1.0)
        close_reason = "sl_hit"

    # Add some noise
    pnl = round(pnl, 3)

    # Simulate additional metrics
    vpin = random.uniform(0.3, 0.7)
    conflict_score = random.uniform(0.0, 0.3) if pnl > 0 else random.uniform(0.2, 0.5)

    return {
        "side": side,
        "pnl_pct": pnl,
        "close_reason": close_reason,
        "vpin": vpin,
        "conflict_score": conflict_score
    }


def _estimate_flags(window: List[Dict], trade: Dict) -> List[str]:
    """Estimate warning flags for loss autopsy."""
    flags = []

    # Check volume
    volumes = [r["volume"] for r in window]
    avg_vol = sum(volumes[:-5]) / (len(volumes) - 5)
    entry_vol = volumes[-5]

    if entry_vol < avg_vol * 0.6:
        flags.append("low_volume_at_entry")

    # Check VPIN
    if trade.get("vpin", 0.5) > 0.60:
        flags.append("high_vpin_at_entry")

    # Check conflict score
    if trade.get("conflict_score", 0.0) > 0.30:
        flags.append("high_conflict_score")

    # Check volatility spike
    ranges = [(r["high"] - r["low"]) / r["low"] for r in window]
    if ranges[-1] > sum(ranges[:-1]) / (len(ranges) - 1) * 2:
        flags.append("volatility_spike")

    return flags


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bootstrap Hermes RAG with historical data")
    parser.add_argument("--months", type=int, default=3, help="Months of history to process")
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT", "SOLUSDT"],
                        help="Symbols to process")
    args = parser.parse_args()

    asyncio.run(bootstrap(args.months, args.symbols))
