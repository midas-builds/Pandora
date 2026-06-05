"""
Liquidity Scorer

Composite liquidity score [0, 1] from spread, depth, and slippage estimate.
Below 0.4 → reduce position size 50%. Below 0.2 → block new positions.
"""

from __future__ import annotations

import logging
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)


# TODO: implement Liquidity Scorer

