"""
Timeframe Scheduler — determines the active analysis cycle.

Logic:
  • M15 mode (15-minute cycle):
    - Active during LONDON + NEW_YORK overlap (13:00-16:00 UTC)
    - High volatility regime (movement_energy > 1.2)
  • M30+ mode (30-minute cycle):
    - Default outside overlap windows
    - Low volatility or RANGING regime

Prompt selection:
  • M15  → system_m15.txt
  • M30+ → system_m30plus.txt
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class TimeframeScheduler:

    def __init__(self):
        self._active_symbol_idx = 0

    def next_interval_s(self) -> float:
        """Returns seconds until next cycle."""
        hour = datetime.now(timezone.utc).hour

        # London-NY overlap: 13-16 UTC → M15
        if 13 <= hour < 16:
            return 900.0   # 15 min

        return 1800.0      # 30 min

    def active_symbol(self) -> str:
        """Rotate through configured symbols each cycle."""
        import os
        symbols = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",")
        symbol  = symbols[self._active_symbol_idx % len(symbols)]
        self._active_symbol_idx += 1
        return symbol.strip()

    def prompt_template(self) -> str:
        """Returns the appropriate prompt filename."""
        interval = self.next_interval_s()
        return "system_m15.txt" if interval == 900.0 else "system_m30plus.txt"
