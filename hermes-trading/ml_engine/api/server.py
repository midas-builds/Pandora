"""
ML Engine API — FastAPI server with LIFO backpressure.

Endpoints:
  GET  /health               -> {"status":"ok","model_loaded":bool,"last_regime":str,"last_inference_ms":int}
  GET  /regime               -> regime atual + guardrails do Redis
  POST /retrain              -> forçar retreino manual
  GET  /timeseal/{sym}/{tf}  -> último TimeSeal gerado
  GET  /volume_profile/{sym} -> POC e VA atuais

Backpressure LIFO (critico):
  - signal_queue: asyncio.Queue(maxsize=1)
  - Se fila cheia: descarta sinal mais antigo antes de adicionar novo
  - inference_worker: processa sinais com age_ms check (descarta >500ms)

Loop principal:
  - Ciclo completo a cada 15min
  - Responder a sinais via LIFO queue
  - Publicar hermes:regime_guardrails (TTL 15min)
  - Publicar hermes:news_scores (TTL 15min)
  - Publicar hermes:volume_profile (TTL 5min)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import uvicorn

logger = logging.getLogger(__name__)

# Configuração
PORT = int(os.getenv("ML_API_PORT", "8000"))
HOST = os.getenv("ML_API_HOST", "0.0.0.0")

# In-memory state
_signal_cache: Dict[str, Any] = {}
_last_regime: str = "ranging_low_vol"
_last_inference_ms: int = 0
_model_loaded: bool = False
_last_cycle_ms: int = 0

# LIFO Queue para backpressure
signal_queue: asyncio.Queue = asyncio.Queue(maxsize=1)

# Redis client (inicializado no startup)
_redis_client: Optional[Any] = None

# Componentes (inicializados no startup)
_regime_classifier = None
_volume_profile_calculator = None
_sentiment_scorer = None
_feature_builder = None
_ensemble = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup/shutdown lifecycle."""
    logger.info("ML Engine API starting on %s:%d", HOST, PORT)

    # Inicializar componentes
    await _initialize_components()

    # Iniciar worker de inferência
    asyncio.create_task(_inference_worker())

    # Iniciar loop principal de ciclo 15min
    asyncio.create_task(_main_cycle_loop())

    yield

    logger.info("ML Engine API shutting down")


async def _initialize_components():
    """Initialize all ML components."""
    global _regime_classifier, _volume_profile_calculator, _sentiment_scorer
    global _feature_builder, _ensemble, _model_loaded

    try:
        from ml_engine.nexus.regime_classifier import RegimeClassifier
        from ml_engine.nexus.volume_profile import VolumeProfileCalculator
        from ml_engine.nexus.sentiment_scorer import NewsSentimentScorer
        from ml_engine.nexus.feature_builder import FeatureBuilder
        from ml_engine.nexus.ensemble import EnsembleModel

        _regime_classifier = RegimeClassifier()
        _volume_profile_calculator = VolumeProfileCalculator()
        _sentiment_scorer = NewsSentimentScorer()
        _feature_builder = FeatureBuilder()
        _ensemble = EnsembleModel()

        _model_loaded = True
        logger.info("All ML components initialized")
    except Exception as e:
        logger.error(f"Failed to initialize components: {e}")
        _model_loaded = False


async def _inference_worker():
    """Worker that processes signals from LIFO queue."""
    global _last_inference_ms

    while True:
        try:
            signal = await signal_queue.get()
            age_ms = time.time() * 1000 - signal.get("ts_ms", 0)

            # Descartar sinais stale (>500ms)
            if age_ms > 500:
                logger.warning(f"Sinal descartado por staleness: {age_ms:.0f}ms")
                continue

            # Processar sinal
            symbol = signal.get("symbol", "BTCUSDT")
            timeframe = signal.get("timeframe", "30m")

            # Aqui chamaria o pipeline completo de inferência
            # Para agora, apenas atualiza cache
            _signal_cache[symbol] = {
                "symbol": symbol,
                "timeframe": timeframe,
                "generated_at_ms": int(time.time() * 1000),
                "regime": _last_regime,
            }

            _last_inference_ms = int(time.time() * 1000)

        except Exception as e:
            logger.error(f"Inference worker error: {e}")
            await asyncio.sleep(1)


async def _main_cycle_loop():
    """Main cycle loop - runs every 15 minutes."""
    global _last_cycle_ms

    while True:
        start_time = time.time()

        try:
            # Publicar regime guardrails
            if _regime_classifier:
                await _regime_classifier.publish_guardrails(
                    _last_regime, 0.75
                )

            # Publicar news scores
            if _sentiment_scorer and _redis_client:
                try:
                    news_scores = await _sentiment_scorer.score_cycle(_redis_client)
                    # Publicar para Redis
                    await _redis_client.hset(
                        "hermes:news_scores",
                        mapping={
                            "news_impact_score": str(news_scores.news_impact_score),
                            "news_sentiment": news_scores.news_sentiment,
                            "news_catalyst_near": str(news_scores.news_catalyst_near),
                            "top_headlines": json.dumps(news_scores.top_headlines),
                            "haiku_summary": news_scores.haiku_summary,
                        }
                    )
                    await _redis_client.expire("hermes:news_scores", 900)  # 15min
                except Exception as e:
                    logger.warning(f"News scores error: {e}")

            # Publicar volume profile
            if _volume_profile_calculator and _redis_client:
                try:
                    # Query OHLCV M5 para BTC
                    # Em produção: db_conn = await asyncpg.connect(...)
                    # profile = await _volume_profile_calculator.calculate("BTCUSDT", db_conn)
                    profile = None  # Placeholder

                    if profile:
                        await _redis_client.hset(
                            "hermes:volume_profile:BTCUSDT",
                            mapping={
                                "poc_price": str(profile.poc_price),
                                "poc_strength": str(profile.poc_strength),
                                "value_area_high": str(profile.value_area_high),
                                "value_area_low": str(profile.value_area_low),
                            }
                        )
                        await _redis_client.expire("hermes:volume_profile:BTCUSDT", 300)  # 5min
                except Exception as e:
                    logger.warning(f"Volume profile error: {e}")

            _last_cycle_ms = int(time.time() * 1000)

        except Exception as e:
            logger.error(f"Main cycle error: {e}")

        # Esperar até o próximo ciclo (15min)
        elapsed = time.time() - start_time
        sleep_time = max(0, 900 - elapsed)  # 15min = 900s
        await asyncio.sleep(sleep_time)


app = FastAPI(
    title="Hermes ML Engine",
    description="Real-time crypto signal inference API with LIFO backpressure",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    """Health check endpoint."""
    return {
        "status": "ok",
        "model_loaded": _model_loaded,
        "last_regime": _last_regime,
        "last_inference_ms": _last_inference_ms,
        "last_cycle_ms": _last_cycle_ms,
    }


@app.get("/regime")
async def get_regime():
    """Get current regime and guardrails from Redis."""
    if not _regime_classifier:
        raise HTTPException(status_code=503, detail="Regime classifier not initialized")

    guardrails = await _regime_classifier.get_current_guardrails()
    if guardrails:
        return {
            "regime": guardrails.regime,
            "regime_confidence": guardrails.regime_confidence,
            "max_leverage": guardrails.max_leverage,
            "max_position_size_pct": guardrails.max_position_size_pct,
            "max_total_exposure_pct": guardrails.max_total_exposure_pct,
            "allow_trading": guardrails.allow_trading,
        }
    return {"regime": _last_regime, "confidence": 0.0}


@app.post("/retrain")
async def retrain():
    """Force manual retreining."""
    if not _ensemble:
        raise HTTPException(status_code=503, detail="Ensemble not initialized")

    # Placeholder for retreining logic
    logger.info("Manual retreining triggered")
    return {"status": "retraining_started", "model_version": "v1.0.0"}


@app.get("/timeseal/{symbol}/{timeframe}")
async def get_timeseal(symbol: str, timeframe: str):
    """Get last TimeSeal for symbol/timeframe."""
    key = f"{symbol.upper()}:{timeframe}"
    signal = _signal_cache.get(key)
    if signal is None:
        raise HTTPException(status_code=404, detail=f"No TimeSeal for {key}")
    return signal


@app.get("/volume_profile/{symbol}")
async def get_volume_profile(symbol: str):
    """Get current volume profile for symbol."""
    if not _volume_profile_calculator:
        raise HTTPException(status_code=503, detail="Volume profile calculator not initialized")

    # Placeholder - in production, query from Redis or DB
    return {
        "symbol": symbol,
        "poc_price": 0.0,
        "poc_strength": 0.0,
        "value_area_high": 0.0,
        "value_area_low": 0.0,
        "poc_entry_quality": "unknown",
    }


@app.post("/signal")
async def process_signal(signal: Dict[str, Any]):
    """
    Process a new signal via LIFO queue.

    If queue is full, drops oldest signal before adding new one.
    """
    signal["ts_ms"] = int(time.time() * 1000)

    # LIFO behavior: drop oldest item if queue is full
    if signal_queue.full():
        try:
            signal_queue.get_nowait()
        except asyncio.QueueEmpty:
            pass

    try:
        signal_queue.put_nowait(signal)
    except asyncio.QueueFull:
        pass  # Extremely rare race condition, just drop it

    return {"status": "queued", "symbol": signal.get("symbol", "unknown")}


if __name__ == "__main__":
    uvicorn.run("server:app", host=HOST, port=PORT, log_level="info")
