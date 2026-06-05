"""
Drift Detector

Population Stability Index (PSI) on 30-day rolling feature distributions.
Triggers model retraining if PSI > 0.25 on any key feature.
"""

from __future__ import annotations

import logging
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)


# TODO: implement Drift Detector

