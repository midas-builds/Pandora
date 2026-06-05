"""CEX Intelligence configuration."""

import os
from dataclasses import dataclass


@dataclass
class CexConfig:
    # gRPC connection to Rust Collector
    collector_grpc_addr: str = os.getenv("COLLECTOR_GRPC_ADDR", "localhost:50051")

    # Symbols to track
    symbols: list[str] = None

    # Prediction interval
    inference_interval_s: float = float(os.getenv("INFERENCE_INTERVAL_S", "60"))

    def __post_init__(self):
        if self.symbols is None:
            raw = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT")
            self.symbols = [s.strip() for s in raw.split(",")]
