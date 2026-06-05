"""
Confidence Decay

Decays ML confidence score over time since last signal update.
Half-life = 5 minutes. Forces re-inference after 15 min.
"""

from __future__ import annotations

import logging
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)


# TODO: implement Confidence Decay

