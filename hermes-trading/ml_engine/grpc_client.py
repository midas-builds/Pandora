"""
gRPC Client for Hermes ML Engine.

Receives high-frequency data from Rust Collector.
Fallback to Redis if gRPC is unavailable.

Services:
  - CollectorData: GetLatestOHLCV, GetMicrostructure, GetOracleSnapshot, StreamTicks
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Dict, Any, Optional, List
from dataclasses import dataclass
from contextlib import asynccontextmanager

import grpc
from google.protobuf.empty_pb2 import Empty

# Generated stubs
from generated import collector_data_pb2, collector_data_pb2_grpc

logger = logging.getLogger(__name__)


@dataclass
class OHLCVCandle:
    """Single OHLCV candle."""
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass
class MicrostructureData:
    """Microstructure snapshot."""
    symbol: str
    vpin: float
    buy_sell_aggressor_ratio: float
    book_delta_velocity: float
    absorption_score: float
    micro_slope: float
    movement_energy: float
    updated_at_ms: int


@dataclass
class OracleSnapshot:
    """Oracle price snapshot."""
    bybit_price: float
    pyth_price: float
    chainlink_price: float
    pyth_deviation_pct: float
    chainlink_deviation_pct: float
    chainlink_dev_gradient_10m: float
    price_oracle_safe: bool
    conflict_score: float
    next_funding_reset_min: int
    funding_timing_risk: str
    session_state: str
    pause_window_active: bool
    updated_at_ms: int


class GRPCClient:
    """
    gRPC client for CollectorData service.

    Automatically falls back to Redis if gRPC is unavailable.
    """

    def __init__(
        self,
        host: str = "localhost",
        port: int = 50051,
        redis_client=None,
        timeout: float = 2.0,
    ):
        self.host = host
        self.port = port
        self.redis = redis_client
        self.timeout = timeout
        self._channel: Optional[grpc.aio.Channel] = None
        self._stub: Optional[collector_data_pb2_grpc.CollectorDataStub] = None
        self._last_success: Optional[float] = None
        self._consecutive_failures = 0

    async def connect(self) -> bool:
        """Establish gRPC connection."""
        try:
            self._channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
            self._stub = collector_data_pb2_grpc.CollectorDataStub(self._channel)
            # Test connection
            await self._stub.GetLatestOHLCV(
                collector_data_pb2.OHLCVRequest(symbol="BTCUSDT", timeframe="1m", limit=1),
                timeout=1.0
            )
            self._last_success = time.time()
            self._consecutive_failures = 0
            logger.info(f"Connected to gRPC server at {self.host}:{self.port}")
            return True
        except Exception as e:
            logger.warning(f"gRPC connection failed: {e}. Will use Redis fallback.")
            self._channel = None
            self._stub = None
            return False

    async def close(self) -> None:
        """Close gRPC connection."""
        if self._channel:
            await self._channel.close()
            self._channel = None
            self._stub = None

    async def get_latest_ohlcv(
        self,
        symbol: str,
        timeframe: str = "1m",
        limit: int = 100,
    ) -> List[OHLCVCandle]:
        """
        Get latest OHLCV candles.

        Falls back to Redis if gRPC unavailable.
        """
        if self._stub:
            try:
                request = collector_data_pb2.OHLCVRequest(
                    symbol=symbol,
                    timeframe=timeframe,
                    limit=limit
                )
                response = await self._stub.GetLatestOHLCV(request, timeout=self.timeout)
                self._last_success = time.time()
                self._consecutive_failures = 0
                return [
                    OHLCVCandle(
                        timestamp_ms=c.timestamp_ms,
                        open=c.open,
                        high=c.high,
                        low=c.low,
                        close=c.close,
                        volume=c.volume,
                    )
                    for c in response.candles
                ]
            except Exception as e:
                logger.warning(f"gRPC GetLatestOHLCV failed: {e}. Using Redis fallback.")
                self._consecutive_failures += 1
                if self._consecutive_failures > 3:
                    await self._reset_stub()

        # Fallback to Redis
        return await self._get_ohlcv_from_redis(symbol, timeframe, limit)

    async def get_microstructure(
        self,
        symbol: str,
    ) -> Optional[MicrostructureData]:
        """
        Get latest microstructure snapshot.

        Falls back to Redis if gRPC unavailable.
        """
        if self._stub:
            try:
                request = collector_data_pb2.MicroRequest(symbol=symbol)
                response = await self._stub.GetMicrostructure(request, timeout=self.timeout)
                self._last_success = time.time()
                self._consecutive_failures = 0
                return MicrostructureData(
                    symbol=response.symbol,
                    vpin=response.vpin,
                    buy_sell_aggressor_ratio=response.buy_sell_aggressor_ratio,
                    book_delta_velocity=response.book_delta_velocity,
                    absorption_score=response.absorption_score,
                    micro_slope=response.micro_slope,
                    movement_energy=response.movement_energy,
                    updated_at_ms=response.updated_at_ms,
                )
            except Exception as e:
                logger.warning(f"gRPC GetMicrostructure failed: {e}. Using Redis fallback.")
                self._consecutive_failures += 1
                if self._consecutive_failures > 3:
                    await self._reset_stub()

        # Fallback to Redis
        return await self._get_microstructure_from_redis(symbol)

    async def get_oracle_snapshot(
        self,
        symbol: str,
    ) -> Optional[OracleSnapshot]:
        """
        Get latest oracle snapshot.

        Falls back to Redis if gRPC unavailable.
        """
        if self._stub:
            try:
                request = collector_data_pb2.OracleRequest(symbol=symbol)
                response = await self._stub.GetOracleSnapshot(request, timeout=self.timeout)
                self._last_success = time.time()
                self._consecutive_failures = 0
                return OracleSnapshot(
                    bybit_price=response.bybit_price,
                    pyth_price=response.pyth_price,
                    chainlink_price=response.chainlink_price,
                    pyth_deviation_pct=response.pyth_deviation_pct,
                    chainlink_deviation_pct=response.chainlink_deviation_pct,
                    chainlink_dev_gradient_10m=response.chainlink_dev_gradient_10m,
                    price_oracle_safe=response.price_oracle_safe,
                    conflict_score=response.conflict_score,
                    next_funding_reset_min=response.next_funding_reset_min,
                    funding_timing_risk=response.funding_timing_risk,
                    session_state=response.session_state,
                    pause_window_active=response.pause_window_active,
                    updated_at_ms=response.updated_at_ms,
                )
            except Exception as e:
                logger.warning(f"gRPC GetOracleSnapshot failed: {e}. Using Redis fallback.")
                self._consecutive_failures += 1
                if self._consecutive_failures > 3:
                    await self._reset_stub()

        # Fallback to Redis
        return await self._get_oracle_from_redis(symbol)

    async def _reset_stub(self) -> None:
        """Reset stub to force reconnection."""
        if self._channel:
            await self._channel.close()
        self._channel = None
        self._stub = None
        self._consecutive_failures = 0

    async def _get_ohlcv_from_redis(
        self,
        symbol: str,
        timeframe: str,
        limit: int,
    ) -> List[OHLCVCandle]:
        """Get OHLCV from Redis (fallback)."""
        if not self.redis:
            return []

        key = f"hermes:ohlcv:{symbol}:{timeframe}"
        try:
            data = await self.redis.lrange(key, -limit, -1)
            candles = []
            for item in data:
                if isinstance(item, bytes):
                    item = item.decode()
                parts = item.split(",")
                if len(parts) >= 6:
                    candles.append(OHLCVCandle(
                        timestamp_ms=int(parts[0]),
                        open=float(parts[1]),
                        high=float(parts[2]),
                        low=float(parts[3]),
                        close=float(parts[4]),
                        volume=float(parts[5]),
                    ))
            return candles
        except Exception as e:
            logger.error(f"Redis OHLCV fetch failed: {e}")
            return []

    async def _get_microstructure_from_redis(
        self,
        symbol: str,
    ) -> Optional[MicrostructureData]:
        """Get microstructure from Redis (fallback)."""
        if not self.redis:
            return None

        key = f"hermes:microstructure:{symbol.lower()}"
        try:
            data = await self.redis.hgetall(key)
            if data:
                return MicrostructureData(
                    symbol=symbol,
                    vpin=float(data.get(b"vpin", 0.5)),
                    buy_sell_aggressor_ratio=float(data.get(b"buy_sell_aggressor_ratio", 0.5)),
                    book_delta_velocity=float(data.get(b"book_delta_velocity", 0.0)),
                    absorption_score=float(data.get(b"absorption_score", 0.5)),
                    micro_slope=float(data.get(b"micro_slope", 0.0)),
                    movement_energy=float(data.get(b"movement_energy", 0.5)),
                    updated_at_ms=int(data.get(b"updated_at_ms", 0)),
                )
        except Exception as e:
            logger.error(f"Redis microstructure fetch failed: {e}")
        return None

    async def _get_oracle_from_redis(
        self,
        symbol: str,
    ) -> Optional[OracleSnapshot]:
        """Get oracle snapshot from Redis (fallback)."""
        if not self.redis:
            return None

        key = "hermes:oracle_snapshot"
        try:
            data = await self.redis.hgetall(key)
            if data:
                return OracleSnapshot(
                    bybit_price=float(data.get(b"bybit_price", 0.0)),
                    pyth_price=float(data.get(b"pyth_price", 0.0)),
                    chainlink_price=float(data.get(b"chainlink_price", 0.0)),
                    pyth_deviation_pct=float(data.get(b"pyth_deviation_pct", 0.0)),
                    chainlink_deviation_pct=float(data.get(b"chainlink_deviation_pct", 0.0)),
                    chainlink_dev_gradient_10m=float(data.get(b"chainlink_dev_gradient_10m", 0.0)),
                    price_oracle_safe=data.get(b"price_oracle_safe") == b"1",
                    conflict_score=float(data.get(b"conflict_score", 0.0)),
                    next_funding_reset_min=int(data.get(b"next_funding_reset_min", 999)),
                    funding_timing_risk=data.get(b"funding_timing_risk", b"low").decode(),
                    session_state=data.get(b"session_state", b"unknown").decode(),
                    pause_window_active=data.get(b"pause_window_active") == b"1",
                    updated_at_ms=int(data.get(b"updated_at_ms", 0)),
                )
        except Exception as e:
            logger.error(f"Redis oracle fetch failed: {e}")
        return None

    @asynccontextmanager
    async def connection(self):
        """Context manager for gRPC connection."""
        try:
            if not self._stub:
                await self.connect()
            yield self
        finally:
            pass  # Don't close on context exit, allow reuse

    @property
    def is_connected(self) -> bool:
        """Check if gRPC connection is active."""
        return self._stub is not None

    @property
    def last_success_ms(self) -> Optional[int]:
        """Get timestamp of last successful request."""
        if self._last_success:
            return int(self._last_success * 1000)
        return None
