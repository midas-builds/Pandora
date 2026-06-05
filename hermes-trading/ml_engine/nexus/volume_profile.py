"""
Volume Profile Calculator

Computes Point of Control (POC), Value Area High/Low, and poc_entry_quality
using a rolling 24h session tick volume distribution.

Query DuckDB: velas M5 dos últimos 2 dias
Criar buckets de preço com largura de 0.1%
POC = bucket com maior volume total
Value Area = conjunto de buckets que somam 70% do volume total

poc_entry_quality logic:
  breakout_from_va=True E POC abaixo do preço (BUY) -> "near_poc_breakout"
  POC abaixo do preço em BUY -> "poc_support"
  inside_value_area=True -> "inside_value_area_no_edge"
  POC acima do preço em BUY -> "poc_resistance"
  Pullback ao topo da VA com POC abaixo -> "above_va_pullback"
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Tuple
import logging

logger = logging.getLogger(__name__)


@dataclass
class VolumeProfileResult:
    """Result of volume profile calculation."""
    poc_price: float
    poc_strength: float  # % of total volume at POC
    value_area_high: float
    value_area_low: float
    poc_relative_to_price: str  # "above", "below", "inside"
    inside_value_area: bool
    breakout_from_va: bool
    poc_entry_quality: str  # "near_poc_breakout", "poc_support", etc.
    total_volume: float
    num_buckets: int


class VolumeProfileCalculator:
    """
    Calculate volume profile from OHLCV data.

    Uses DuckDB for efficient window queries over historical data.
    """

    def __init__(self, bucket_width_pct: float = 0.001, lookback_days: int = 2):
        """
        Args:
            bucket_width_pct: Price bucket width as percentage (default 0.1%)
            lookback_days: How many days of history to analyze
        """
        self.bucket_width_pct = bucket_width_pct
        self.lookback_days = lookback_days
        self.value_area_pct = 0.70  # 70% of volume

    def calculate(self, symbol: str, db_conn, current_price: Optional[float] = None) -> VolumeProfileResult:
        """
        Calculate volume profile from OHLCV data.

        Args:
            symbol: Trading symbol (e.g., "BTCUSDT")
            db_conn: DuckDB connection
            current_price: Current price for relative calculations (optional)

        Returns:
            VolumeProfileResult with all calculated fields
        """
        # Query OHLCV M5 data from last 2 days
        # Note: DuckDB uses positional parameters ($1, $2) for parameterized queries
        query = """
            SELECT time, open, high, low, close, volume
            FROM ohlcv
            WHERE symbol = $1
              AND timeframe = '5m'
              AND time > NOW() - INTERVAL ? DAY
            ORDER BY time
        """

        try:
            df = db_conn.execute(query, [symbol, self.lookback_days]).fetchdf()
        except Exception as e:
            logger.error(f"Failed to query OHLCV for {symbol}: {e}")
            return self._default_result(current_price)

        if len(df) == 0:
            return self._default_result(current_price)

        # Calculate volume profile from candles
        profile = self._build_volume_profile(df, current_price)

        return profile

    def _build_volume_profile(self, df, current_price: Optional[float]) -> VolumeProfileResult:
        """Build volume profile from OHLCV DataFrame."""
        if len(df) == 0:
            return self._default_result(current_price)

        # Get price range
        low_price = df['low'].min()
        high_price = df['high'].max()
        price_range = high_price - low_price

        # Calculate bucket width in price units based on the asset price level (e.g., 0.1% of the lowest price).
        # This keeps the price buckets stable and avoids noise or hyper-fragmentation under compressed ranges.
        bucket_width = low_price * self.bucket_width_pct if low_price > 0 else 1.0

        # Create buckets and accumulate volume
        buckets = {}
        for _, row in df.iterrows():
            # Use close price for bucket assignment
            close_price = row['close']
            volume = row['volume']

            # Calculate bucket index
            bucket_idx = int((close_price - low_price) / bucket_width)
            bucket_price = low_price + bucket_idx * bucket_width

            if bucket_price not in buckets:
                buckets[bucket_price] = 0.0
            buckets[bucket_price] += volume

        if not buckets:
            return self._default_result(current_price)

        # Find POC (Point of Control) - bucket with highest volume
        poc_price = max(buckets, key=buckets.get)
        poc_volume = buckets[poc_price]
        total_volume = sum(buckets.values())

        # POC strength: % of total volume at POC
        poc_strength = poc_volume / total_volume if total_volume > 0 else 0.0

        # Calculate Value Area (70% of volume)
        # Sort buckets by volume descending
        sorted_buckets = sorted(buckets.items(), key=lambda x: x[1], reverse=True)

        # Accumulate until we reach 70% of total volume
        cumulative_volume = 0.0
        value_area_prices = []
        for bucket_price, bucket_vol in sorted_buckets:
            value_area_prices.append(bucket_price)
            cumulative_volume += bucket_vol
            if cumulative_volume >= total_volume * self.value_area_pct:
                break

        value_area_high = max(value_area_prices)
        value_area_low = min(value_area_prices)

        # Determine POC relative to current price
        if current_price is None:
            current_price = df['close'].iloc[-1]

        if poc_price > current_price:
            poc_relative_to_price = "above"
        elif poc_price < current_price:
            poc_relative_to_price = "below"
        else:
            poc_relative_to_price = "inside"

        # Check if inside value area
        inside_value_area = value_area_low <= current_price <= value_area_high

        # Check breakout from value area
        breakout_from_va = current_price > value_area_high or current_price < value_area_low

        # Calculate POC entry quality
        poc_entry_quality = self._calculate_poc_entry_quality(
            breakout_from_va=breakout_from_va,
            poc_price=poc_price,
            current_price=current_price,
            inside_value_area=inside_value_area,
            value_area_high=value_area_high,
            value_area_low=value_area_low,
        )

        return VolumeProfileResult(
            poc_price=round(poc_price, 2),
            poc_strength=round(poc_strength, 4),
            value_area_high=round(value_area_high, 2),
            value_area_low=round(value_area_low, 2),
            poc_relative_to_price=poc_relative_to_price,
            inside_value_area=inside_value_area,
            breakout_from_va=breakout_from_va,
            poc_entry_quality=poc_entry_quality,
            total_volume=round(total_volume, 2),
            num_buckets=len(buckets),
        )

    def _calculate_poc_entry_quality(
        self,
        breakout_from_va: bool,
        poc_price: float,
        current_price: float,
        inside_value_area: bool,
        value_area_high: float,
        value_area_low: float,
    ) -> str:
        """
        Calculate POC entry quality based on position relative to POC and VA.

        Logic:
          breakout_from_va=True AND POC below price → "near_poc_breakout"
          POC below price AND inside VA → "poc_support"
          inside_value_area=True → "inside_value_area_no_edge"
          POC above price → "poc_resistance"
          Pullback to top of VA with POC below → "above_va_pullback"
        """
        is_buy_context = poc_price < current_price  # POC below price = bullish support
        is_sell_context = poc_price > current_price  # POC above price = bearish resistance

        if breakout_from_va and is_buy_context:
            # Price broke out above VA, POC is below (support)
            return "near_poc_breakout"

        if is_buy_context and inside_value_area:
            # BUY with POC below and price inside VA
            return "poc_support"

        if is_buy_context and not inside_value_area and current_price > value_area_high:
            # Pullback to top of VA with POC below
            return "above_va_pullback"

        if inside_value_area:
            # Inside value area with no clear edge
            return "inside_value_area_no_edge"

        if is_sell_context:
            # POC above price = resistance
            return "poc_resistance"

        return "inside_value_area_no_edge"

    def _default_result(self, current_price: Optional[float]) -> VolumeProfileResult:
        """Return default result when data is unavailable."""
        price = current_price or 0.0
        return VolumeProfileResult(
            poc_price=price,
            poc_strength=0.0,
            value_area_high=price,
            value_area_low=price,
            poc_relative_to_price="unknown",
            inside_value_area=True,
            breakout_from_va=False,
            poc_entry_quality="unknown",
            total_volume=0.0,
            num_buckets=0,
        )

    def calculate_from_timeseal(self, timeseal, db_conn) -> VolumeProfileResult:
        """Convenience method to calculate from TimeSeal dataclass."""
        return self.calculate(
            symbol=timeseal.symbol,
            db_conn=db_conn,
            current_price=timeseal.bybit_price,
        )
