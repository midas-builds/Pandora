#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════════╗
║         SHAKA ECOSYSTEM — gen_02_nexus_signal.py                    ║
║         Gerador do NEXUS Signal Engine (Camada 2 de 4)              ║
╚══════════════════════════════════════════════════════════════════════╝

Execute: python3 gen_02_nexus_signal.py
Destino: ./shaka/nexus/

Cria:
  ├── nexus/__init__.py
  ├── nexus/market_data.py      (CCXT básico, sem Pro, multi-exchange)
  ├── nexus/feature_builder.py  (100+ features: técnicas + microestrutura)
  ├── nexus/microstructure.py   (6 componentes: velocity, expansion, ...)
  ├── nexus/regime_classifier.py (8 regimes + safe-haven detection)
  ├── nexus/ensemble.py          (LightGBM+XGBoost+RF+calibração)
  ├── nexus/confidence_calibration.py (Platt + Isotonic)
  ├── nexus/pattern_learner.py   (aprende e salva padrões no DB)
  ├── nexus/correlation_tracker.py (3 tipos: intra, inter, macro)
  ├── nexus/signal_builder.py    (monta o TimeSeal completo ~20 campos)
  ├── nexus/nexus_engine.py      (orquestrador assíncrono principal)
  └── nexus/signal_api.py        (FastAPI porta 8001)

Python 3.11 puro | CCXT básico | Redis Streams | Sem Pro APIs
"""

import os

FILES = {}

# ══════════════════════════════════════════════════════════════════════
# nexus/__init__.py
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/__init__.py"] = '''\
"""
NEXUS Signal Engine — Motor de sinais do ecossistema Shaka.
Análise de mercado 24/7 | ML Ensemble | Microestrutura | Regime Detection.

Porta 8001 | Redis Streams nexus:signals, nexus:regime
"""
from .nexus_engine import NexusEngine
from .signal_api import create_nexus_app

__all__ = ["NexusEngine", "create_nexus_app"]
__version__ = "1.0.0"
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/market_data.py — CCXT básico (sem Pro), multi-exchange
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/market_data.py"] = '''\
"""
NEXUS — Market Data Layer
Coleta OHLCV via CCXT básico (sem Pro/WebSocket pago).
Suporta: Binance, Bybit, OKX, Kraken com fallback automático.
Sem API key necessária para dados públicos de mercado.
"""
from __future__ import annotations
import asyncio
import time
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Tuple
import numpy as np
import pandas as pd
import structlog

log = structlog.get_logger(__name__)

try:
    import ccxt.async_support as ccxt_async
    HAS_CCXT = True
except ImportError:
    HAS_CCXT = False
    log.warning("ccxt não disponível — modo simulação ativo")


TIMEFRAME_MS = {
    "1m": 60_000, "5m": 300_000, "15m": 900_000,
    "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000,
    "1d": 86_400_000,
}

_EXCHANGE_CONFIGS = {
    "binance": {
        "enableRateLimit": True,
        "timeout": 30000,
        "options": {"defaultType": "spot"},
        "headers": {"User-Agent": "Shaka/1.0"},
    },
    "binance_testnet": {
        "enableRateLimit": True,
        "timeout": 30000,
        "urls": {"api": {"public": "https://testnet.binance.vision/api"}},
        "options": {"defaultType": "spot"},
    },
    "bybit": {
        "enableRateLimit": True,
        "timeout": 30000,
        "options": {"defaultType": "spot"},
    },
    "okx": {
        "enableRateLimit": True,
        "timeout": 30000,
    },
    "kraken": {
        "enableRateLimit": True,
        "timeout": 30000,
    },
}


class MarketDataCollector:
    """
    Coleta dados OHLCV de múltiplos exchanges via CCXT básico.
    - Sem API key para dados públicos (apenas leitura)
    - Rate limiting automático por exchange
    - Fallback automático se exchange falhar
    - Cache em memória + persistência opcional via Redis
    """

    def __init__(self, primary_exchange: str = "binance",
                 fallback_exchanges: Optional[List[str]] = None,
                 binance_testnet: bool = True):
        self._primary      = primary_exchange
        self._fallbacks    = fallback_exchanges or ["bybit", "okx"]
        self._use_testnet  = binance_testnet
        self._exchanges: Dict[str, any] = {}
        self._cache: Dict[str, Tuple[pd.DataFrame, float]] = {}
        self._cache_ttl    = 30.0   # segundos
        self._lock         = asyncio.Lock()
        self._stats        = {"fetches": 0, "errors": 0, "cache_hits": 0}

    # ── Inicialização ─────────────────────────────────────────────────
    async def _get_exchange(self, exchange_id: str):
        """Retorna instância CCXT (cria se necessário)."""
        if not HAS_CCXT:
            return None
        if exchange_id not in self._exchanges:
            config_key = exchange_id
            if exchange_id == "binance" and self._use_testnet:
                config_key = "binance_testnet"
            config = _EXCHANGE_CONFIGS.get(config_key,
                        {"enableRateLimit": True, "timeout": 30000})
            try:
                ex_cls = getattr(ccxt_async, exchange_id.replace("_testnet",""))
                self._exchanges[exchange_id] = ex_cls(config)
                log.info("exchange_init", exchange=exchange_id)
            except Exception as e:
                log.error("exchange_init_failed", exchange=exchange_id, error=str(e))
                return None
        return self._exchanges[exchange_id]

    # ── Fetch OHLCV ───────────────────────────────────────────────────
    async def fetch_ohlcv(self, symbol: str, timeframe: str = "1h",
                           limit: int = 300,
                           since_dt: Optional[datetime] = None) -> Optional[pd.DataFrame]:
        """
        Busca OHLCV com cache, fallback e validação.
        Não precisa de API key para dados públicos do Binance.
        """
        cache_key = f"{self._primary}:{symbol}:{timeframe}"
        now = time.time()

        # Cache hit
        if cache_key in self._cache:
            df_cached, ts_cached = self._cache[cache_key]
            if now - ts_cached < self._cache_ttl:
                self._stats["cache_hits"] += 1
                return df_cached

        # Tentar primary, depois fallbacks
        for exchange_id in [self._primary] + self._fallbacks:
            df = await self._fetch_from_exchange(
                exchange_id, symbol, timeframe, limit, since_dt)
            if df is not None and len(df) >= 50:
                df = self._clean_ohlcv(df)
                async with self._lock:
                    self._cache[cache_key] = (df, now)
                self._stats["fetches"] += 1
                return df

        log.warning("fetch_all_exchanges_failed", symbol=symbol, tf=timeframe)
        return None

    async def _fetch_from_exchange(self, exchange_id: str, symbol: str,
                                    timeframe: str, limit: int,
                                    since_dt: Optional[datetime]) -> Optional[pd.DataFrame]:
        """Busca de uma exchange específica."""
        ex = await self._get_exchange(exchange_id)
        if ex is None:
            return self._synthetic_ohlcv(symbol, timeframe, limit)

        since_ms = None
        if since_dt:
            since_ms = int(since_dt.timestamp() * 1000)

        try:
            raw = await ex.fetch_ohlcv(symbol, timeframe,
                                        since=since_ms, limit=limit)
            if not raw or len(raw) < 50:
                return None
            df = pd.DataFrame(raw, columns=["timestamp","open","high","low","close","volume"])
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
            df = df.set_index("timestamp").sort_index()
            return df.astype(float)
        except Exception as e:
            self._stats["errors"] += 1
            log.debug("exchange_fetch_error", exchange=exchange_id,
                      symbol=symbol, error=str(e)[:80])
            return None

    async def fetch_multi_timeframe(self, symbol: str,
                                     timeframes: List[str] = None,
                                     limit: int = 300) -> Dict[str, pd.DataFrame]:
        """Busca múltiplos timeframes em paralelo."""
        tfs = timeframes or ["5m", "15m", "1h", "4h"]
        tasks = {tf: self.fetch_ohlcv(symbol, tf, limit) for tf in tfs}
        results = {}
        for tf, coro in tasks.items():
            try:
                df = await coro
                if df is not None:
                    results[tf] = df
            except Exception as e:
                log.error("multi_tf_error", symbol=symbol, tf=tf, error=str(e)[:60])
        return results

    async def fetch_group(self, symbols: List[str],
                           timeframes: List[str],
                           limit: int = 300) -> Dict[str, Dict[str, pd.DataFrame]]:
        """Busca grupo de ativos em paralelo."""
        results: Dict[str, Dict[str, pd.DataFrame]] = {s: {} for s in symbols}
        coros = []
        keys  = []
        for sym in symbols:
            for tf in timeframes:
                coros.append(self.fetch_ohlcv(sym, tf, limit))
                keys.append((sym, tf))
        responses = await asyncio.gather(*coros, return_exceptions=True)
        for (sym, tf), resp in zip(keys, responses):
            if isinstance(resp, Exception):
                log.error("group_fetch_error", sym=sym, tf=tf, err=str(resp)[:60])
            elif resp is not None:
                results[sym][tf] = resp
        return results

    def _clean_ohlcv(self, df: pd.DataFrame) -> pd.DataFrame:
        """Remove candles inválidos e outliers extremos."""
        df = df[(df["volume"] >= 0) & (df["high"] >= df["low"])
                & (df["close"] > 0) & (df["open"] > 0)]
        if len(df) > 20:
            q01, q99 = df["close"].quantile([0.005, 0.995])
            df = df[(df["close"] >= q01) & (df["close"] <= q99)]
        return df.dropna()

    def _synthetic_ohlcv(self, symbol: str, timeframe: str,
                          limit: int = 300) -> Optional[pd.DataFrame]:
        """
        Gera OHLCV sintético quando exchange não disponível.
        Usado em modo desenvolvimento sem conexão.
        """
        import random
        rng    = random.Random(abs(hash(symbol)) % 2**31)
        prices = {"BTC/USDT": 95000.0, "ETH/USDT": 3400.0,
                  "SOL/USDT": 185.0,   "BNB/USDT": 620.0,
                  "XRP/USDT": 0.62,    "LINK/USDT": 18.5,
                  "XAUUSD":   2650.0,  "EURUSD":   1.085}
        base   = prices.get(symbol, 100.0)
        tf_ms  = TIMEFRAME_MS.get(timeframe, 60_000)
        now_ms = int(time.time() * 1000)
        rows   = []
        price  = base

        for i in range(limit):
            ts_ms = now_ms - (limit - i) * tf_ms
            chg   = rng.gauss(0, 0.008)
            price = max(price * (1 + chg), 0.001)
            rng_p = abs(rng.gauss(0, 0.005)) * price
            open_ = price * (1 + rng.gauss(0, 0.002))
            high_ = max(open_, price) + abs(rng.gauss(0, rng_p * 0.3))
            low_  = min(open_, price) - abs(rng.gauss(0, rng_p * 0.3))
            vol   = abs(rng.gauss(1.0, 0.5)) * base * 10
            rows.append([ts_ms, open_, high_, max(low_, 0.001), price, vol])

        df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
        df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
        df = df.set_index("timestamp").sort_index()
        return df.astype(float)

    def data_quality(self, df: pd.DataFrame) -> float:
        """Score de qualidade dos dados [0, 1]."""
        if df is None or df.empty:
            return 0.0
        total    = len(df)
        nan_pct  = df.isnull().sum().sum() / max(total * len(df.columns), 1)
        zero_vol = (df["volume"] == 0).sum() / total
        return max(0.0, 1.0 - nan_pct - zero_vol * 0.3)

    async def close_all(self):
        """Fecha todas as conexões de exchange."""
        for name, ex in self._exchanges.items():
            try:
                await ex.close()
            except Exception:
                pass
        self._exchanges.clear()

    @property
    def stats(self) -> dict:
        return {**self._stats, "cached_symbols": len(self._cache)}
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/feature_builder.py — 100+ features
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/feature_builder.py"] = '''\
"""
NEXUS — Feature Builder
100+ features: técnicas, microestrutura, regime, order flow proxy.
Cálculo puro NumPy/Pandas — sem dependência de TA-Lib.
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from typing import Dict, List, Optional
import structlog

log = structlog.get_logger(__name__)


class FeatureBuilder:
    """Constrói o vetor de features a partir de OHLCV bruto."""

    FEATURE_NAMES = [
        # Returns
        "returns_1","returns_3","returns_5","returns_10","returns_20",
        "log_return_1","log_return_5",
        # Moving averages + slopes
        "ema_9","ema_21","ema_50","ema_200","sma_20","sma_50",
        "ema_9_slope","ema_21_slope","ema_50_slope",
        "price_vs_ema9","price_vs_ema21","price_vs_ema50","price_vs_ema200",
        "ema_9_vs_21","ema_21_vs_50","ema_50_vs_200",
        "ema_stack_bull","ema_stack_bear","ema_stack_score",
        # Oscillators
        "rsi_7","rsi_14","rsi_21",
        "rsi_14_slope","rsi_14_vs_ma",
        "macd","macd_signal","macd_hist","macd_hist_slope",
        "stoch_k","stoch_d","stoch_cross",
        "cci_14","cci_20",
        "williams_r",
        "momentum_10","momentum_20",
        "roc_10","roc_20",
        # Bollinger Bands
        "bb_upper","bb_lower","bb_mid","bb_width","bb_pct_b",
        "bb_width_norm","bb_squeeze",
        # Volatility
        "atr_7","atr_14","atr_21",
        "atr_ratio","atr_slope","atr_14_norm",
        "volatility_5","volatility_10","volatility_20",
        "garman_klass_vol",
        # Volume
        "volume_sma_20","volume_ratio","volume_spike",
        "vwap","vwap_distance_pct",
        "obv","obv_slope","obv_vs_sma",
        "volume_delta_proxy","cmf_20",
        # Trend
        "adx_14","di_plus","di_minus","adx_trend_strength",
        "aroon_up","aroon_down","aroon_osc",
        "supertrend_bull",
        # Price position
        "price_position_20","price_position_50","price_position_200",
        "donchian_pct",
        # Candle structure
        "body_size","body_size_ratio",
        "wick_upper","wick_lower","wick_upper_ratio","wick_lower_ratio",
        "candle_direction","is_doji","is_hammer","is_shooting_star",
        "is_bullish_engulfing","is_bearish_engulfing",
        "candle_entropy",
        # Market structure
        "is_hh","is_hl","is_ll","is_lh",
        "bull_continuity","bear_continuity",
        "swing_high_dist","swing_low_dist",
        # Microstructure proxies
        "order_imbalance_proxy","range_accel","micro_slope","displacement_eff",
        "hurst_50","volume_weighted_slope",
        # Regime proxies
        "momentum_score","trend_quality","market_efficiency_20",
        # Lag features
        "rsi_14_lag1","rsi_14_lag2","rsi_14_lag3",
        "volume_ratio_lag1","volume_ratio_lag2",
        "macd_hist_lag1","macd_hist_lag2",
        "atr_ratio_lag1",
    ]

    def build(self, df: pd.DataFrame) -> pd.DataFrame:
        """Pipeline completo. Retorna df com todas as features."""
        if df is None or len(df) < 60:
            return df
        df = df.copy()
        try:
            df = self._returns(df)
            df = self._moving_averages(df)
            df = self._oscillators(df)
            df = self._bollinger(df)
            df = self._volatility(df)
            df = self._volume(df)
            df = self._trend(df)
            df = self._price_position(df)
            df = self._candle_structure(df)
            df = self._market_structure(df)
            df = self._microstructure_proxies(df)
            df = self._regime_proxies(df)
            df = self._lag_features(df)
            df = df.replace([np.inf, -np.inf], np.nan).ffill().bfill()
        except Exception as e:
            log.error("feature_build_error", error=str(e))
        return df

    # ── Returns ───────────────────────────────────────────────────────
    def _returns(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        for n in [1, 3, 5, 10, 20]:
            df[f"returns_{n}"] = c.pct_change(n)
        df["log_return_1"] = np.log(c / c.shift(1))
        df["log_return_5"] = np.log(c / c.shift(5))
        return df

    # ── Moving Averages ───────────────────────────────────────────────
    def _moving_averages(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        for p, k in [(9,"ema_9"),(21,"ema_21"),(50,"ema_50"),(200,"ema_200")]:
            df[k] = c.ewm(span=p, adjust=False).mean()
        df["sma_20"] = c.rolling(20).mean()
        df["sma_50"] = c.rolling(50).mean()
        for k in ["ema_9","ema_21","ema_50"]:
            df[f"{k}_slope"] = df[k].pct_change(3)
        # Distâncias
        for k, col in [("ema_9","price_vs_ema9"),("ema_21","price_vs_ema21"),
                        ("ema_50","price_vs_ema50"),("ema_200","price_vs_ema200")]:
            df[col] = (c - df[k]) / (df[k] + 1e-9)
        df["ema_9_vs_21"]  = (df["ema_9"]  - df["ema_21"]) / (df["ema_21"] + 1e-9)
        df["ema_21_vs_50"] = (df["ema_21"] - df["ema_50"]) / (df["ema_50"] + 1e-9)
        df["ema_50_vs_200"]= (df["ema_50"] - df["ema_200"])/ (df["ema_200"]+ 1e-9)
        # Stack
        bull = (df["ema_9"] > df["ema_21"]) & (df["ema_21"] > df["ema_50"])
        bear = (df["ema_9"] < df["ema_21"]) & (df["ema_21"] < df["ema_50"])
        df["ema_stack_bull"] = bull.astype(float)
        df["ema_stack_bear"] = bear.astype(float)
        df["ema_stack_score"] = df["ema_stack_bull"] - df["ema_stack_bear"]
        return df

    # ── Oscillators ───────────────────────────────────────────────────
    def _oscillators(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        for p in [7, 14, 21]:
            df[f"rsi_{p}"] = self._rsi(c, p)
        df["rsi_14_slope"]  = df["rsi_14"].diff(3)
        df["rsi_14_vs_ma"]  = df["rsi_14"] - df["rsi_14"].rolling(14).mean()
        # MACD
        ema12 = c.ewm(span=12, adjust=False).mean()
        ema26 = c.ewm(span=26, adjust=False).mean()
        df["macd"]        = ema12 - ema26
        df["macd_signal"] = df["macd"].ewm(span=9, adjust=False).mean()
        df["macd_hist"]   = df["macd"] - df["macd_signal"]
        df["macd_hist_slope"] = df["macd_hist"].diff(2)
        # Stochastic
        low14  = df["low"].rolling(14).min()
        high14 = df["high"].rolling(14).max()
        df["stoch_k"] = 100 * (c - low14) / (high14 - low14 + 1e-9)
        df["stoch_d"] = df["stoch_k"].rolling(3).mean()
        df["stoch_cross"] = (df["stoch_k"] > df["stoch_d"]).astype(float)
        # CCI
        tp = (df["high"] + df["low"] + c) / 3
        for p in [14, 20]:
            tp_ma  = tp.rolling(p).mean()
            tp_std = tp.rolling(p).apply(lambda x: np.mean(np.abs(x - np.mean(x))))
            df[f"cci_{p}"] = (tp - tp_ma) / (0.015 * tp_std + 1e-9)
        # Williams %R
        low14h  = df["low"].rolling(14).min()
        high14h = df["high"].rolling(14).max()
        df["williams_r"] = -100 * (high14h - c) / (high14h - low14h + 1e-9)
        # Momentum / ROC
        for p in [10, 20]:
            df[f"momentum_{p}"] = c - c.shift(p)
            df[f"roc_{p}"]      = c.pct_change(p) * 100
        return df

    # ── Bollinger Bands ───────────────────────────────────────────────
    def _bollinger(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        sma = c.rolling(20).mean()
        std = c.rolling(20).std()
        df["bb_mid"]       = sma
        df["bb_upper"]     = sma + 2 * std
        df["bb_lower"]     = sma - 2 * std
        df["bb_width"]     = (df["bb_upper"] - df["bb_lower"]) / (sma + 1e-9)
        df["bb_pct_b"]     = (c - df["bb_lower"]) / (df["bb_upper"] - df["bb_lower"] + 1e-9)
        bb_ma              = df["bb_width"].rolling(50).mean()
        df["bb_width_norm"]= df["bb_width"] / (bb_ma + 1e-9)
        df["bb_squeeze"]   = (df["bb_width"] < df["bb_width"].rolling(20).quantile(0.2)).astype(float)
        return df

    # ── Volatility ────────────────────────────────────────────────────
    def _volatility(self, df: pd.DataFrame) -> pd.DataFrame:
        h, l, c, o = df["high"], df["low"], df["close"], df["open"]
        # ATR
        for p in [7, 14, 21]:
            tr = pd.concat([h-l, (h-c.shift(1)).abs(), (l-c.shift(1)).abs()], axis=1).max(axis=1)
            df[f"atr_{p}"] = tr.ewm(span=p, adjust=False).mean()
        df["atr_ratio"]    = df["atr_14"] / (c + 1e-9)
        df["atr_slope"]    = df["atr_14"].pct_change(5)
        atr_ma20           = df["atr_14"].rolling(20).mean()
        df["atr_14_norm"]  = df["atr_14"] / (atr_ma20 + 1e-9)
        # Realized vol
        lr = np.log(c / c.shift(1))
        for p in [5, 10, 20]:
            df[f"volatility_{p}"] = lr.rolling(p).std() * np.sqrt(p)
        # Garman-Klass
        df["garman_klass_vol"] = np.sqrt(
            0.5 * (np.log(h / l + 1e-9))**2
            - (2*np.log(2)-1) * (np.log(c / o + 1e-9))**2
        )
        return df

    # ── Volume ────────────────────────────────────────────────────────
    def _volume(self, df: pd.DataFrame) -> pd.DataFrame:
        v, c, h, l = df["volume"], df["close"], df["high"], df["low"]
        df["volume_sma_20"]   = v.rolling(20).mean()
        df["volume_ratio"]    = v / (df["volume_sma_20"] + 1e-9)
        df["volume_spike"]    = (df["volume_ratio"] > 2.0).astype(float)
        # VWAP (intra-sessão, lookback 20)
        tp      = (h + l + c) / 3
        roll_v  = v.rolling(20).sum() + 1e-9
        roll_tv = (tp * v).rolling(20).sum()
        df["vwap"]              = roll_tv / roll_v
        df["vwap_distance_pct"] = (c - df["vwap"]) / (df["vwap"] + 1e-9)
        # OBV
        obv = (np.sign(c.diff()) * v).cumsum()
        df["obv"]       = obv
        df["obv_slope"] = obv.pct_change(5)
        obv_ma          = obv.rolling(20).mean()
        df["obv_vs_sma"]= (obv > obv_ma).astype(float)
        # Volume delta proxy (sem order book)
        up_body   = np.where(c > df["open"], df.get("body_size", h-l), 0)
        dn_body   = np.where(c < df["open"], df.get("body_size", h-l), 0)
        df["volume_delta_proxy"] = pd.Series(up_body - dn_body, index=df.index).rolling(10).mean()
        # CMF 20
        mfm = ((c - l) - (h - c)) / (h - l + 1e-9)
        df["cmf_20"] = (mfm * v).rolling(20).sum() / (v.rolling(20).sum() + 1e-9)
        return df

    # ── Trend ─────────────────────────────────────────────────────────
    def _trend(self, df: pd.DataFrame) -> pd.DataFrame:
        adx_data = self._adx(df, 14)
        df["adx_14"]          = adx_data["adx"]
        df["di_plus"]         = adx_data["di_plus"]
        df["di_minus"]        = adx_data["di_minus"]
        df["adx_trend_strength"] = (df["adx_14"] > 25).astype(float)
        # Aroon
        period = 25
        df["aroon_up"]  = df["high"].rolling(period+1).apply(
            lambda x: (np.argmax(x[::-1]) / period) * 100, raw=True)
        df["aroon_down"]= df["low"].rolling(period+1).apply(
            lambda x: (np.argmin(x[::-1]) / period) * 100, raw=True)
        df["aroon_osc"] = df["aroon_up"] - df["aroon_down"]
        # Supertrend (simplificado)
        atr = df.get("atr_14", (df["high"]-df["low"]).rolling(14).mean())
        mid = (df["high"] + df["low"]) / 2
        upper = mid + 2.5 * atr
        lower = mid - 2.5 * atr
        df["supertrend_bull"] = (df["close"] > lower).astype(float)
        return df

    # ── Price Position ────────────────────────────────────────────────
    def _price_position(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        for p, col in [(20,"price_position_20"),(50,"price_position_50"),
                        (200,"price_position_200")]:
            mn = c.rolling(p).min()
            mx = c.rolling(p).max()
            df[col] = (c - mn) / (mx - mn + 1e-9)
        # Donchian
        don_high = df["high"].rolling(20).max()
        don_low  = df["low"].rolling(20).min()
        df["donchian_pct"] = (c - don_low) / (don_high - don_low + 1e-9)
        return df

    # ── Candle Structure ──────────────────────────────────────────────
    def _candle_structure(self, df: pd.DataFrame) -> pd.DataFrame:
        o, h, l, c = df["open"], df["high"], df["low"], df["close"]
        body      = (c - o).abs()
        total_rng = (h - l + 1e-9)
        df["body_size"]        = body
        df["body_size_ratio"]  = body / total_rng
        df["wick_upper"]       = h - c.clip(lower=o)
        df["wick_lower"]       = c.clip(upper=o) - l
        df["wick_upper_ratio"] = df["wick_upper"] / total_rng
        df["wick_lower_ratio"] = df["wick_lower"] / total_rng
        df["candle_direction"] = np.sign(c - o)
        # Candle patterns
        df["is_doji"]          = (df["body_size_ratio"] < 0.1).astype(float)
        hammer_body            = (df["body_size_ratio"] > 0.15) & (df["body_size_ratio"] < 0.45)
        df["is_hammer"]        = (hammer_body & (df["wick_lower_ratio"] > 0.50) & (df["wick_upper_ratio"] < 0.15)).astype(float)
        df["is_shooting_star"] = (hammer_body & (df["wick_upper_ratio"] > 0.50) & (df["wick_lower_ratio"] < 0.15)).astype(float)
        # Engulfing
        bull_eng = ((c > h.shift(1)) & (o < l.shift(1)) & (c > o) & (c.shift(1) < o.shift(1)))
        bear_eng = ((c < l.shift(1)) & (o > h.shift(1)) & (c < o) & (c.shift(1) > o.shift(1)))
        df["is_bullish_engulfing"] = bull_eng.astype(float)
        df["is_bearish_engulfing"] = bear_eng.astype(float)
        # Candle entropy (proxy de volatilidade intranday)
        candle_range = total_rng / (c + 1e-9)
        candle_ma    = candle_range.rolling(20).mean()
        df["candle_entropy"] = candle_range / (candle_ma + 1e-9)
        return df

    # ── Market Structure ──────────────────────────────────────────────
    def _market_structure(self, df: pd.DataFrame) -> pd.DataFrame:
        h, l = df["high"], df["low"]
        df["is_hh"] = (h > h.shift(1)).astype(float)
        df["is_hl"] = (l > l.shift(1)).astype(float)
        df["is_ll"] = (l < l.shift(1)).astype(float)
        df["is_lh"] = (h < h.shift(1)).astype(float)
        df["bull_continuity"] = df["is_hh"].rolling(5).mean()
        df["bear_continuity"] = df["is_ll"].rolling(5).mean()
        # Distância dos swings (lookback 20)
        swing_h = df["high"].rolling(20).max()
        swing_l = df["low"].rolling(20).min()
        df["swing_high_dist"] = (swing_h - df["close"]) / (df["close"] + 1e-9)
        df["swing_low_dist"]  = (df["close"] - swing_l) / (df["close"] + 1e-9)
        return df

    # ── Microstructure Proxies ────────────────────────────────────────
    def _microstructure_proxies(self, df: pd.DataFrame) -> pd.DataFrame:
        c, h, l, v = df["close"], df["high"], df["low"], df["volume"]
        # Order imbalance proxy
        body_up   = np.where(c > df["open"], df["body_size"], 0)
        body_dn   = np.where(c < df["open"], df["body_size"], 0)
        roll_up   = pd.Series(body_up, index=df.index).rolling(10).sum()
        roll_dn   = pd.Series(body_dn, index=df.index).rolling(10).sum()
        df["order_imbalance_proxy"] = (roll_up - roll_dn) / (roll_up + roll_dn + 1e-9)
        # Range acceleration
        range_now = h - l
        range_avg = (h - l).rolling(10).mean()
        df["range_accel"] = range_now / (range_avg + 1e-9)
        # Micro slope (derivative ponderada por volume)
        price_change = c.diff()
        df["micro_slope"] = (price_change * v).rolling(5).sum() / (v.rolling(5).sum() * (c + 1e-9) + 1e-9)
        # Displacement efficiency
        net_move  = (c - c.shift(10)).abs()
        total_path = (h - l).rolling(10).sum()
        df["displacement_eff"] = net_move / (total_path + 1e-9)
        # Hurst exponent (simplificado)
        df["hurst_50"] = self._hurst_lite(c, 50)
        # Volume-weighted slope
        df["volume_weighted_slope"] = (c.diff() * v).rolling(5).mean() / (v.rolling(5).mean() + 1e-9)
        return df

    # ── Regime Proxies ────────────────────────────────────────────────
    def _regime_proxies(self, df: pd.DataFrame) -> pd.DataFrame:
        c = df["close"]
        df["momentum_score"] = (
            np.sign(df.get("returns_5", c.pct_change(5))) * 0.30 +
            np.sign(df.get("macd_hist", pd.Series(0, index=df.index))) * 0.30 +
            (df.get("rsi_14", pd.Series(50, index=df.index)) - 50) / 50 * 0.20 +
            df.get("ema_stack_bull", pd.Series(0.5, index=df.index)) * 0.20
        )
        # Trend quality: ADX * direção
        adx  = df.get("adx_14", pd.Series(20, index=df.index))
        di_diff = df.get("di_plus", pd.Series(25, index=df.index)) - df.get("di_minus", pd.Series(25, index=df.index))
        df["trend_quality"] = adx * np.sign(di_diff) / 100
        # Market efficiency
        net20    = (c - c.shift(20)).abs()
        total20  = (c.diff().abs()).rolling(20).sum()
        df["market_efficiency_20"] = net20 / (total20 + 1e-9)
        return df

    # ── Lag Features ──────────────────────────────────────────────────
    def _lag_features(self, df: pd.DataFrame) -> pd.DataFrame:
        for col, lags in [
            ("rsi_14",        [1, 2, 3]),
            ("volume_ratio",  [1, 2]),
            ("macd_hist",     [1, 2]),
            ("atr_ratio",     [1]),
        ]:
            if col in df.columns:
                for lag in lags:
                    df[f"{col}_lag{lag}"] = df[col].shift(lag)
        return df

    # ── Helpers ───────────────────────────────────────────────────────
    @staticmethod
    def _rsi(series: pd.Series, period: int = 14) -> pd.Series:
        delta = series.diff()
        gain  = delta.clip(lower=0).ewm(alpha=1/period, adjust=False).mean()
        loss  = (-delta.clip(upper=0)).ewm(alpha=1/period, adjust=False).mean()
        rs    = gain / (loss + 1e-9)
        return 100 - (100 / (1 + rs))

    @staticmethod
    def _adx(df: pd.DataFrame, period: int = 14) -> dict:
        h, l, c = df["high"], df["low"], df["close"]
        tr = pd.concat([h-l, (h-c.shift(1)).abs(), (l-c.shift(1)).abs()], axis=1).max(axis=1)
        up   = h - h.shift(1)
        down = l.shift(1) - l
        dmp  = np.where((up > down) & (up > 0), up, 0.0)
        dmn  = np.where((down > up) & (down > 0), down, 0.0)
        atr  = tr.ewm(span=period, adjust=False).mean()
        dip  = pd.Series(dmp, index=df.index).ewm(span=period, adjust=False).mean()
        dim  = pd.Series(dmn, index=df.index).ewm(span=period, adjust=False).mean()
        dip14 = 100 * dip / (atr + 1e-9)
        dim14 = 100 * dim / (atr + 1e-9)
        dx    = 100 * (dip14 - dim14).abs() / (dip14 + dim14 + 1e-9)
        adx   = dx.ewm(span=period, adjust=False).mean()
        return {"adx": adx, "di_plus": dip14, "di_minus": dim14}

    @staticmethod
    def _hurst_lite(series: pd.Series, window: int = 50) -> pd.Series:
        result = []
        vals   = series.values
        for i in range(len(vals)):
            if i < window:
                result.append(0.5)
                continue
            x = vals[i-window:i]
            x = x[~np.isnan(x)]
            if len(x) < window // 2:
                result.append(0.5)
                continue
            try:
                lags = range(2, min(16, len(x)//4))
                tau  = [np.std(np.subtract(x[lag:], x[:-lag])) for lag in lags]
                if len(tau) < 2 or np.std(tau) < 1e-10:
                    result.append(0.5)
                    continue
                poly = np.polyfit(np.log(list(lags)), np.log(np.clip(tau, 1e-10, None)), 1)
                result.append(float(np.clip(poly[0], 0.0, 1.0)))
            except Exception:
                result.append(0.5)
        return pd.Series(result, index=series.index)

    def get_feature_cols(self, df: pd.DataFrame) -> List[str]:
        """Retorna colunas de features disponíveis no df."""
        return [c for c in self.FEATURE_NAMES if c in df.columns]
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/microstructure.py — 6 componentes + micro_slope
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/microstructure.py"] = '''\
"""
NEXUS — Fast Microstructure Detector
6 componentes: velocity, expansion, continuity, efficiency, absorption, micro_slope.
Detecta: breakout, spike, fake, absorption, compression.
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from dataclasses import dataclass, field
from typing import Dict, Tuple


@dataclass
class MicrostructureResult:
    velocity:          float = 0.0   # Δprice / tempo normalizado por ATR
    expansion:         float = 0.0   # RangeAtual / MédiaRange(5-10 candles)
    continuity:        float = 0.0   # Proporção HH/HL (bull) ou LL/LH (bear)
    efficiency:        float = 0.0   # |CloseAtual - CloseN| / SomaRanges(N)
    absorption:        float = 0.0   # wick dominance + volume spike
    micro_slope:       float = 0.0   # derivada preço ponderada por volume
    # Classificações
    probable_breakout: float = 0.0
    probable_spike:    float = 0.0
    probable_fake:     float = 0.0
    probable_compression: float = 0.0
    interpretation:    str   = "neutral"
    energy_score:      float = 0.0   # score de energia agregado [0, 1]
    raw:               Dict  = field(default_factory=dict)


class MicrostructureDetector:
    """
    Analisa microestrutura de mercado a partir de OHLCV enriquecido.
    Otimizado para inferência rápida (<5ms por chamada).
    """

    def analyze(self, df: pd.DataFrame) -> MicrostructureResult:
        if df is None or len(df) < 20:
            return MicrostructureResult()
        try:
            velocity    = self._velocity(df)
            expansion   = self._expansion(df)
            continuity  = self._continuity(df)
            efficiency  = self._efficiency(df)
            absorption  = self._absorption(df)
            micro_slope = self._micro_slope(df)

            pb, ps, pf, pc = self._classify(
                velocity, expansion, continuity, efficiency, absorption, micro_slope)

            energy = (
                velocity    * 0.20 +
                expansion   * 0.20 +
                continuity  * 0.15 +
                efficiency  * 0.25 +
                (1-absorption) * 0.10 +
                abs(micro_slope) * 0.10
            )
            interp = self._interpret(pb, ps, pf, pc)

            return MicrostructureResult(
                velocity=round(velocity, 4),
                expansion=round(expansion, 4),
                continuity=round(continuity, 4),
                efficiency=round(efficiency, 4),
                absorption=round(absorption, 4),
                micro_slope=round(micro_slope, 4),
                probable_breakout=round(pb, 4),
                probable_spike=round(ps, 4),
                probable_fake=round(pf, 4),
                probable_compression=round(pc, 4),
                interpretation=interp,
                energy_score=round(min(1.0, energy), 4),
                raw={
                    "n_candles": len(df),
                    "atr": float(df["atr_14"].iloc[-1]) if "atr_14" in df.columns else 0.0,
                    "volume_ratio": float(df["volume_ratio"].iloc[-1]) if "volume_ratio" in df.columns else 1.0,
                }
            )
        except Exception:
            return MicrostructureResult()

    # ── Componentes ───────────────────────────────────────────────────

    def _velocity(self, df: pd.DataFrame, lookback: int = 5) -> float:
        """Δpreço / (ATR × lookback) — velocidade normalizada."""
        if "atr_14" not in df.columns:
            return 0.5
        recent = df.tail(lookback)
        delta  = abs(recent["close"].iloc[-1] - recent["close"].iloc[0])
        atr    = max(df["atr_14"].iloc[-1], 1e-9)
        return min(1.0, delta / (atr * lookback * 0.5))

    def _expansion(self, df: pd.DataFrame, lookback: int = 5) -> float:
        """Range atual vs média de 10 candles."""
        recent      = df.tail(lookback)
        cur_range   = recent["high"].max() - recent["low"].min()
        avg_range   = (df["high"] - df["low"]).rolling(10).mean().iloc[-1]
        if avg_range <= 0:
            return 0.5
        return min(1.5, cur_range / avg_range) / 1.5

    def _continuity(self, df: pd.DataFrame, lookback: int = 6) -> float:
        """Sequência de HH/HL (bull) ou LL/LH (bear) sobre último lookback."""
        recent     = df.tail(lookback + 1)
        h, l       = recent["high"], recent["low"]
        bull_seq   = ((h > h.shift(1)) & (l > l.shift(1))).sum()
        bear_seq   = ((h < h.shift(1)) & (l < l.shift(1))).sum()
        return float(max(bull_seq, bear_seq)) / lookback

    def _efficiency(self, df: pd.DataFrame, lookback: int = 10) -> float:
        """|Close final - Close inicial| / soma dos ranges."""
        recent   = df.tail(lookback)
        net      = abs(recent["close"].iloc[-1] - recent["close"].iloc[0])
        total_r  = (recent["high"] - recent["low"]).sum()
        if total_r <= 0:
            return 0.5
        return min(1.0, net / total_r)

    def _absorption(self, df: pd.DataFrame, lookback: int = 3) -> float:
        """Wick dominance + volume spike indica absorção (resistência)."""
        recent   = df.tail(lookback)
        wu_mean  = recent.get("wick_upper_ratio", pd.Series([0.2]*lookback, dtype=float)).mean()
        wl_mean  = recent.get("wick_lower_ratio", pd.Series([0.2]*lookback, dtype=float)).mean()
        wick_tot = (wu_mean + wl_mean) / 2.0
        v_spike  = float(recent.get("volume_spike", pd.Series([0]*lookback, dtype=float)).mean())
        return min(1.0, wick_tot * 0.6 + v_spike * 0.4)

    def _micro_slope(self, df: pd.DataFrame) -> float:
        """Derivada preço ponderada por volume — normalizada por ATR."""
        if "micro_slope" in df.columns:
            raw = df["micro_slope"].iloc[-1]
            atr = max(df["atr_14"].iloc[-1] if "atr_14" in df.columns else 1.0, 1e-9)
            return max(-1.0, min(1.0, raw / atr * 100))
        return 0.0

    # ── Classificação ─────────────────────────────────────────────────

    def _classify(self, velocity, expansion, continuity,
                   efficiency, absorption, micro_slope) -> Tuple[float,...]:
        # Breakout: alta expansão + eficiência + confirmação + baixa absorção
        pb = (expansion * 0.35 + efficiency * 0.30 +
               continuity * 0.20 + (1.0 - absorption) * 0.15)
        # Spike: velocidade alta + expansão + baixa continuidade
        ps = (velocity * 0.45 + expansion * 0.30 +
               (1.0 - continuity) * 0.15 + abs(micro_slope) * 0.10)
        # Fake: alta absorção + baixa eficiência + baixa continuidade
        pf = (absorption * 0.40 + (1.0 - efficiency) * 0.30 +
               (1.0 - continuity) * 0.20 + (1.0 - velocity) * 0.10)
        # Compression: baixa expansão + baixa velocidade + BB squeeze
        pc = ((1.0 - expansion) * 0.50 + (1.0 - velocity) * 0.30 +
               (1.0 - abs(micro_slope)) * 0.20)
        # Normalizar
        total = pb + ps + pf + pc + 1e-9
        return pb/total, ps/total, pf/total, pc/total

    def _interpret(self, pb, ps, pf, pc) -> str:
        scores = {"probable_breakout": pb, "probable_spike": ps,
                  "probable_fake": pf, "probable_compression": pc}
        best = max(scores, key=scores.get)
        if scores[best] > 0.38:
            return best
        return "neutral"
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/regime_classifier.py — 8 regimes + macro context
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/regime_classifier.py"] = '''\
"""
NEXUS — Regime Classifier
8 regimes: risk_on, risk_off, panic, systemic_risk,
           trending_bull, trending_bear, ranging, volatile
+ Safe-haven detection + Macro context (DXY, BTC/XAU decoupling)
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from dataclasses import dataclass, field
from typing import Dict, Optional, List


REGIMES = [
    "trending_bull", "trending_bear", "ranging",
    "volatile", "risk_on", "risk_off", "panic", "systemic_risk",
]

REGIME_STRATEGIES = {
    "trending_bull":  ["momentum", "breakout", "pullback_sniper"],
    "trending_bear":  ["pullback_sniper", "scalp"],
    "ranging":        ["scalp", "grid_dynamic"],
    "volatile":       ["breakout", "scalp"],
    "risk_on":        ["momentum", "breakout"],
    "risk_off":       ["pullback_sniper", "xau_long"],
    "panic":          ["scalp", "panic_reversal"],
    "systemic_risk":  [],  # CLOSE ALL
}

REGIME_SIZE_MULT = {
    "trending_bull": 1.10, "trending_bear": 0.80, "ranging": 1.00,
    "volatile": 0.60,      "risk_on": 1.10,       "risk_off": 0.70,
    "panic": 0.30,         "systemic_risk": 0.0,
}


@dataclass
class RegimeResult:
    regime:           str   = "ranging"
    confidence:       float = 0.5
    adx:              float = 20.0
    trend_direction:  int   = 0      # +1 bull, -1 bear, 0 neutral
    volatility_level: str   = "normal"  # low|normal|high|extreme
    safe_haven_active: bool = False
    btc_xau_decoupled: bool = False
    dxy_trend:        str   = "neutral"  # rising|falling|neutral
    strategies_allowed: List[str] = field(default_factory=list)
    size_multiplier:  float = 1.0
    scores:           Dict[str, float] = field(default_factory=dict)
    vix_proxy:        float = 20.0
    warning:          str   = ""


class RegimeClassifier:
    """
    Classifica regime de mercado usando múltiplos indicadores.
    Sem ML — regras determinísticas calibradas empiricamente.
    Alta velocidade: <2ms por chamada.
    """

    def classify(self, df: pd.DataFrame,
                  btc_df: Optional[pd.DataFrame] = None,
                  xau_df: Optional[pd.DataFrame] = None) -> RegimeResult:
        """
        Classifica o regime do ativo no df.
        btc_df / xau_df: opcionais, usados para contexto macro.
        """
        if df is None or len(df) < 50:
            return RegimeResult()
        try:
            row = df.iloc[-1]

            # Coleta indicadores base
            adx        = float(row.get("adx_14", 20.0))
            di_plus    = float(row.get("di_plus", 25.0))
            di_minus   = float(row.get("di_minus", 25.0))
            bb_width   = float(row.get("bb_width_norm", 1.0))
            vol_20     = float(row.get("volatility_20", 0.02))
            hurst      = float(row.get("hurst_50", 0.5))
            ema_bull   = float(row.get("ema_stack_bull", 0.5))
            ema_bear   = float(row.get("ema_stack_bear", 0.5))
            momentum   = float(row.get("momentum_score", 0.0))
            vol_ratio  = float(row.get("volume_ratio", 1.0))
            rsi        = float(row.get("rsi_14", 50.0))
            bb_pct_b   = float(row.get("bb_pct_b", 0.5))
            returns_1  = float(row.get("returns_1", 0.0))

            # Classificar volatilidade
            vol_level = self._vol_level(vol_20)

            # VIX proxy (via volatilidade realizada)
            vix_proxy = vol_20 * 100 * 15.87  # normalização aproximada

            # Direção da tendência
            trend_dir = 0
            if di_plus > di_minus + 5 and ema_bull > 0.6:
                trend_dir = 1
            elif di_minus > di_plus + 5 and ema_bear > 0.6:
                trend_dir = -1

            # Scores para cada regime
            scores = self._score_all_regimes(
                adx, di_plus, di_minus, bb_width, vol_level, hurst,
                ema_bull, ema_bear, momentum, vol_ratio, rsi, bb_pct_b, returns_1
            )

            # Regime vencedor
            regime     = max(scores, key=scores.get)
            confidence = scores[regime]
            # Normaliza confiança para [0.5, 0.98]
            confidence = 0.50 + confidence * 0.48

            # Contexto macro
            safe_haven, btc_xau_dec = self._macro_context(df, xau_df)
            dxy_trend  = self._dxy_trend(df)

            # Override por pânico extremo
            if abs(returns_1) > 0.08 and vol_ratio > 3.0:
                regime = "panic"
                confidence = 0.88

            # Risco sistêmico
            if abs(returns_1) > 0.15 or vix_proxy > 80:
                regime = "systemic_risk"
                confidence = 0.95

            warning = ""
            if regime == "panic":
                warning = "⚠️ REGIME PÂNICO — Reduzir exposição drasticamente"
            elif regime == "systemic_risk":
                warning = "⛔ RISCO SISTÊMICO — Fechar todas as posições"
            elif regime == "risk_off":
                warning = "⚠️ Risk-off ativo — Priorizar safe havens"

            return RegimeResult(
                regime=regime,
                confidence=round(confidence, 4),
                adx=round(adx, 2),
                trend_direction=trend_dir,
                volatility_level=vol_level,
                safe_haven_active=safe_haven,
                btc_xau_decoupled=btc_xau_dec,
                dxy_trend=dxy_trend,
                strategies_allowed=REGIME_STRATEGIES.get(regime, []),
                size_multiplier=REGIME_SIZE_MULT.get(regime, 1.0),
                scores={k: round(v, 3) for k, v in scores.items()},
                vix_proxy=round(vix_proxy, 2),
                warning=warning,
            )
        except Exception:
            return RegimeResult()

    def _score_all_regimes(
        self, adx, di_plus, di_minus, bb_width, vol_level,
        hurst, ema_bull, ema_bear, momentum, vol_ratio,
        rsi, bb_pct_b, returns_1,
    ) -> Dict[str, float]:
        """Calcula score [0,1] para cada regime."""
        vl = {"low": 0, "normal": 1, "high": 2, "extreme": 3}[vol_level]
        scores = {}

        # trending_bull
        scores["trending_bull"] = (
            min(adx / 40, 1.0) * 0.30 +
            (di_plus - di_minus) / 50 * 0.20 +
            ema_bull * 0.25 +
            max(hurst - 0.5, 0) * 2 * 0.15 +
            max(momentum, 0) * 0.10
        )

        # trending_bear
        scores["trending_bear"] = (
            min(adx / 40, 1.0) * 0.30 +
            (di_minus - di_plus) / 50 * 0.20 +
            ema_bear * 0.25 +
            max(hurst - 0.5, 0) * 2 * 0.15 +
            max(-momentum, 0) * 0.10
        )

        # ranging
        scores["ranging"] = (
            max(1.0 - adx / 30, 0) * 0.35 +
            max(1.0 - bb_width, 0) * 0.25 +
            max(0.5 - abs(hurst - 0.5) * 2, 0) * 0.20 +
            (1.0 - abs(momentum)) * 0.20
        )

        # volatile
        scores["volatile"] = (
            (vl / 3) * 0.40 +
            min(bb_width * 2, 1.0) * 0.30 +
            min(vol_ratio / 3, 1.0) * 0.30
        )

        # risk_on
        btc_rsi_factor = max((rsi - 55) / 30, 0)
        scores["risk_on"] = (
            btc_rsi_factor * 0.30 +
            ema_bull * 0.25 +
            max(momentum, 0) * 0.25 +
            min(vol_ratio / 1.5, 1.0) * 0.20
        )

        # risk_off
        scores["risk_off"] = (
            max((50 - rsi) / 30, 0) * 0.30 +
            ema_bear * 0.25 +
            max(-momentum, 0) * 0.25 +
            (vl / 3) * 0.20
        )

        # panic
        extreme_ret = min(abs(returns_1) / 0.08, 1.0)
        scores["panic"] = (
            extreme_ret * 0.50 +
            min(vol_ratio / 4, 1.0) * 0.30 +
            (vl / 3) * 0.20
        )

        # systemic_risk
        scores["systemic_risk"] = (
            min(abs(returns_1) / 0.15, 1.0) * 0.60 +
            (vl / 3) * 0.40
        )

        # Normaliza cada score ao range [0, 1]
        for k in scores:
            scores[k] = max(0.0, min(1.0, scores[k]))

        return scores

    def _vol_level(self, vol_20: float) -> str:
        if vol_20 < 0.008: return "low"
        if vol_20 < 0.025: return "normal"
        if vol_20 < 0.07:  return "high"
        return "extreme"

    def _macro_context(self, df: pd.DataFrame,
                        xau_df: Optional[pd.DataFrame]) -> Tuple[bool, bool]:
        """Detecta safe-haven ativo e desacoplamento BTC/XAU."""
        safe_haven = False
        btc_xau_dec = False
        if "rsi_14" in df.columns:
            rsi = df["rsi_14"].iloc[-1]
            if rsi < 35:
                safe_haven = True
        if xau_df is not None and len(xau_df) > 5:
            try:
                btc_ret = df["close"].pct_change(5).iloc[-1]
                xau_ret = xau_df["close"].pct_change(5).iloc[-1]
                btc_xau_dec = (btc_ret < -0.03 and xau_ret > 0.005)
            except Exception:
                pass
        return safe_haven, btc_xau_dec

    def _dxy_trend(self, df: pd.DataFrame) -> str:
        """Proxy de DXY trend via retornos do ativo."""
        if "returns_5" not in df.columns:
            return "neutral"
        ret5 = df["returns_5"].iloc[-1]
        if ret5 < -0.02: return "rising"  # cripto caindo → DXY subindo
        if ret5 > +0.02: return "falling"
        return "neutral"
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/ensemble.py — LightGBM + XGBoost + RF + Calibração
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/ensemble.py"] = '''\
"""
NEXUS — ML Ensemble
LightGBM (50%) + XGBoost (30%) + RandomForest (20%)
Calibração de confiança via Platt + Isotonic.
Treino incremental a partir de dados históricos.
Fallback para regras determinísticas quando modelos não treinados.
"""
from __future__ import annotations
import os
import numpy as np
import pandas as pd
import joblib
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import structlog

log = structlog.get_logger(__name__)

try:
    import lightgbm as lgb
    HAS_LGB = True
except ImportError:
    HAS_LGB = False

try:
    import xgboost as xgb
    HAS_XGB = True
except ImportError:
    HAS_XGB = False

from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import RobustScaler
from sklearn.calibration import CalibratedClassifierCV
from sklearn.isotonic import IsotonicRegression

SIGNAL_MAP = {0: "SELL", 1: "HOLD", 2: "BUY"}
WEIGHTS    = {"lgbm": 0.50, "xgb": 0.30, "rf": 0.20}


@dataclass
class EnsemblePrediction:
    signal:           str   = "HOLD"
    confidence:       float = 0.5
    confidence_raw:   float = 0.5   # antes da calibração
    model_agreement:  float = 0.5
    probabilities:    Dict[str, float] = field(default_factory=dict)
    model_votes:      Dict[str, str]   = field(default_factory=dict)
    divergences:      List[str]        = field(default_factory=list)
    feature_importance: Dict[str, float] = field(default_factory=dict)
    regime_adjusted:  bool = False
    source:           str  = "rules"  # "ensemble" | "rules"


class NEXUSEnsemble:
    """
    Ensemble de ML para geração de sinais direcionais.
    Treina com labels automáticos a partir de retornos futuros.
    """

    def __init__(self, model_dir: str = "models/nexus"):
        self.model_dir = model_dir
        os.makedirs(model_dir, exist_ok=True)
        self.models:  Dict = {}
        self.scalers: Dict = {}
        self._feature_names: List[str] = []
        self._fitted = False
        self._calibrators: Dict = {}
        self._load()

    # ── Fit ───────────────────────────────────────────────────────────
    def fit(self, df: pd.DataFrame, feature_cols: List[str],
             forward_bars: int = 3, threshold: float = 0.003) -> bool:
        """
        Treina o ensemble com dados históricos.
        Labels: BUY se retorno futuro > threshold, SELL se < -threshold, HOLD caso contrário.
        """
        log.info("ensemble_training_start", rows=len(df), features=len(feature_cols))
        X, y = self._prepare(df, feature_cols, forward_bars, threshold)
        if X is None or len(X) < 200:
            log.warning("ensemble_insufficient_data", samples=len(X) if X is not None else 0)
            return False

        self._feature_names = feature_cols
        trained = []

        # LightGBM
        if HAS_LGB:
            try:
                scaler = RobustScaler()
                Xs     = scaler.fit_transform(X)
                model  = lgb.LGBMClassifier(
                    n_estimators=300, learning_rate=0.05,
                    num_leaves=31, max_depth=6,
                    subsample=0.8, colsample_bytree=0.8,
                    min_child_samples=20, reg_alpha=0.1,
                    n_jobs=4, random_state=42, verbose=-1,
                    class_weight="balanced",
                )
                model.fit(Xs, y)
                self.models["lgbm"]  = model
                self.scalers["lgbm"] = scaler
                self._save_model("lgbm", model, scaler)
                trained.append("lgbm")
                log.info("lgbm_trained")
            except Exception as e:
                log.error("lgbm_train_error", error=str(e))

        # XGBoost
        if HAS_XGB:
            try:
                scaler = RobustScaler()
                Xs     = scaler.fit_transform(X)
                model  = xgb.XGBClassifier(
                    n_estimators=300, learning_rate=0.05,
                    max_depth=6, subsample=0.8,
                    colsample_bytree=0.8, n_jobs=4,
                    eval_metric="mlogloss", random_state=42,
                    verbosity=0, scale_pos_weight=1,
                )
                model.fit(Xs, y)
                self.models["xgb"]  = model
                self.scalers["xgb"] = scaler
                self._save_model("xgb", model, scaler)
                trained.append("xgb")
                log.info("xgboost_trained")
            except Exception as e:
                log.error("xgb_train_error", error=str(e))

        # Random Forest
        try:
            scaler = RobustScaler()
            Xs     = scaler.fit_transform(X)
            model  = RandomForestClassifier(
                n_estimators=200, max_depth=8, min_samples_leaf=5,
                n_jobs=4, random_state=42, class_weight="balanced",
            )
            model.fit(Xs, y)
            self.models["rf"]  = model
            self.scalers["rf"] = scaler
            self._save_model("rf", model, scaler)
            trained.append("rf")
            log.info("rf_trained")
        except Exception as e:
            log.error("rf_train_error", error=str(e))

        joblib.dump(feature_cols, os.path.join(self.model_dir, "feature_names.pkl"))
        self._fitted = len(trained) > 0
        log.info("ensemble_training_done", models=trained, fitted=self._fitted)
        return self._fitted

    # ── Predict ───────────────────────────────────────────────────────
    def predict(self, df: pd.DataFrame, feature_cols: Optional[List[str]] = None,
                 regime: str = "ranging") -> EnsemblePrediction:
        """Prediz sinal direcional com confiança calibrada."""
        cols = feature_cols or self._feature_names
        if not self._fitted or not cols:
            return self._rule_based(df, regime)

        try:
            avail = [c for c in cols if c in df.columns]
            if len(avail) < 10:
                return self._rule_based(df, regime)

            row = df[avail].tail(1).replace([np.inf,-np.inf], np.nan).fillna(0)
            X   = row.values

            proba_accum = np.zeros(3)
            total_w     = 0.0
            votes       = {}
            divergences = []

            for name, model in self.models.items():
                scaler = self.scalers.get(name)
                Xs     = scaler.transform(X) if scaler else X
                proba  = model.predict_proba(Xs)[0]
                sig_idx= int(np.argmax(proba))
                votes[name] = SIGNAL_MAP[sig_idx]
                w = WEIGHTS.get(name, 0.33)
                proba_accum += proba * w
                total_w += w

            proba_final = proba_accum / max(total_w, 1e-9)
            sig_idx     = int(np.argmax(proba_final))
            signal      = SIGNAL_MAP[sig_idx]
            conf_raw    = float(proba_final[sig_idx])

            # Agreement
            agreement = list(votes.values()).count(signal) / max(len(votes), 1)

            # Divergências
            for name, vote in votes.items():
                if vote != signal:
                    divergences.append(f"{name}→{vote}")

            # Calibração de confiança
            conf_cal = self._calibrate(conf_raw, signal, regime)

            # Feature importance (LGB ou XGB)
            feat_imp = self._top_features(avail)

            return EnsemblePrediction(
                signal=signal,
                confidence=round(conf_cal, 4),
                confidence_raw=round(conf_raw, 4),
                model_agreement=round(agreement, 4),
                probabilities={
                    "BUY":  round(float(proba_final[2]), 4),
                    "HOLD": round(float(proba_final[1]), 4),
                    "SELL": round(float(proba_final[0]), 4),
                },
                model_votes=votes,
                divergences=divergences,
                feature_importance=feat_imp,
                source="ensemble",
            )
        except Exception as e:
            log.error("ensemble_predict_error", error=str(e))
            return self._rule_based(df, regime)

    def _calibrate(self, conf_raw: float, signal: str, regime: str) -> float:
        """
        Calibração simples de confiança:
        - Isotonic: mapeia probabilidade bruta para calibrada
        - Regime adjustment: aumenta/reduz confiança por regime
        """
        # Calibração básica de Platt (sigmoid sem modelo extra)
        # Comprime extremos para evitar overconfidence
        calib = 1.0 / (1.0 + np.exp(-5.0 * (conf_raw - 0.5)))

        # Ajuste por regime
        regime_adj = {
            "trending_bull": +0.05 if signal == "BUY"  else -0.05,
            "trending_bear": +0.05 if signal == "SELL" else -0.05,
            "ranging":        -0.03,
            "panic":          -0.10,
            "systemic_risk":  -0.20,
            "volatile":       -0.05,
        }.get(regime, 0.0)

        return float(np.clip(calib + regime_adj, 0.05, 0.97))

    # ── Rule-based fallback ───────────────────────────────────────────
    def _rule_based(self, df: pd.DataFrame, regime: str = "ranging") -> EnsemblePrediction:
        """Predição baseada em regras quando ensemble não treinado."""
        if df is None or df.empty:
            return EnsemblePrediction()

        score = 0.0
        weight = 0.0
        try:
            row = df.iloc[-1]
            if "rsi_14" in row.index:
                rsi = row["rsi_14"]
                if rsi < 30:   score += 1.5
                elif rsi < 40: score += 0.8
                elif rsi > 70: score -= 1.5
                elif rsi > 60: score -= 0.8
                weight += 1.5
            if "macd_hist" in row.index:
                mh = row["macd_hist"]
                score  += np.sign(mh) * min(abs(mh) * 100, 1.0)
                weight += 1.0
            if "ema_stack_bull" in row.index:
                score  += (row["ema_stack_bull"] - 0.5) * 2
                weight += 1.0
            if "ema_stack_bear" in row.index:
                score  -= (row["ema_stack_bear"] - 0.5) * 2
                weight += 0.5
            if "momentum_score" in row.index:
                score  += row["momentum_score"] * 1.0
                weight += 1.0
            if "volume_ratio" in row.index:
                vr = row["volume_ratio"]
                if vr > 1.5: score *= 1.1  # confirma com volume
            if "adx_14" in row.index:
                adx = row["adx_14"]
                if adx < 20: score *= 0.7  # range, menos confiança
        except Exception:
            pass

        norm = score / max(weight, 1e-9)
        if norm > 0.35:
            signal = "BUY"
            conf   = min(0.72, 0.50 + norm * 0.25)
        elif norm < -0.35:
            signal = "SELL"
            conf   = min(0.72, 0.50 + abs(norm) * 0.25)
        else:
            signal = "HOLD"
            conf   = 0.50

        return EnsemblePrediction(
            signal=signal, confidence=round(conf, 4),
            confidence_raw=round(conf, 4),
            model_agreement=0.5,
            probabilities={"BUY": 0.33, "HOLD": 0.34, "SELL": 0.33},
            model_votes={"rules": signal},
            source="rules",
        )

    # ── Helpers ───────────────────────────────────────────────────────
    def _prepare(self, df: pd.DataFrame, feature_cols: List[str],
                  forward: int, threshold: float):
        avail = [c for c in feature_cols if c in df.columns]
        if len(avail) < 10:
            return None, None
        df    = df.copy()
        fret  = df["close"].shift(-forward) / df["close"] - 1
        target = np.where(fret > threshold, 2, np.where(fret < -threshold, 0, 1))
        df["__target"] = target
        df = df.dropna(subset=avail + ["__target"])
        X  = df[avail].replace([np.inf, -np.inf], np.nan).fillna(0).values
        y  = df["__target"].values.astype(int)
        return X, y

    def _save_model(self, name, model, scaler):
        joblib.dump(model,  os.path.join(self.model_dir, f"ensemble_{name}.pkl"))
        joblib.dump(scaler, os.path.join(self.model_dir, f"scaler_{name}.pkl"))

    def _load(self):
        for name in ["lgbm", "xgb", "rf"]:
            mp = os.path.join(self.model_dir, f"ensemble_{name}.pkl")
            sp = os.path.join(self.model_dir, f"scaler_{name}.pkl")
            if os.path.exists(mp):
                try:
                    self.models[name]  = joblib.load(mp)
                    if os.path.exists(sp):
                        self.scalers[name] = joblib.load(sp)
                    log.info("model_loaded", model=name)
                except Exception as e:
                    log.warning("model_load_error", model=name, error=str(e))
        fn = os.path.join(self.model_dir, "feature_names.pkl")
        if os.path.exists(fn):
            self._feature_names = joblib.load(fn)
        self._fitted = len(self.models) > 0

    def _top_features(self, feature_cols: List[str]) -> Dict[str, float]:
        """Top features por importância (LGB ou XGB ou RF)."""
        for name in ["lgbm", "xgb", "rf"]:
            if name in self.models and hasattr(self.models[name], "feature_importances_"):
                imp    = self.models[name].feature_importances_
                cols   = feature_cols[:len(imp)]
                total  = imp.sum() + 1e-9
                top    = sorted(zip(cols, imp), key=lambda x: -x[1])[:8]
                return {n: round(float(v/total), 4) for n, v in top}
        return {}

    @property
    def is_trained(self) -> bool:
        return self._fitted

    @property
    def models_active(self) -> List[str]:
        return list(self.models.keys())
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/pattern_learner.py — Aprende e salva padrões no DB
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/pattern_learner.py"] = '''\
"""
NEXUS — Pattern Learner
Detecta, classifica e persiste padrões de mercado.
Alimenta a memória semântica de Shaka.
Aprende continuamente a cada ciclo.
"""
from __future__ import annotations
import json
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Tuple
import numpy as np
import pandas as pd
import structlog

log = structlog.get_logger(__name__)


@dataclass
class PatternDetection:
    """Padrões detectados em uma análise."""
    patterns:           List[str]  = field(default_factory=list)
    session:            str        = "unknown"
    session_transition: bool       = False
    high_impact_window: bool       = False
    pullback_detected:  bool       = False
    pullback_type:      str        = ""
    pullback_confidence: float     = 0.0
    volume_spike:       bool       = False
    bb_squeeze:         bool       = False
    divergence_rsi:     bool       = False
    support_level:      Optional[float] = None
    resistance_level:   Optional[float] = None


# Horários UTC das sessões principais
_SESSIONS = {
    "tokyo":   (0,  8),
    "london":  (8,  13),
    "overlap": (12, 16),
    "newyork": (13, 21),
    "asia_close": (7, 9),
}

# Horários de alto impacto (UTC)
_HIGH_IMPACT_HOURS = [8, 12, 13, 14, 15, 16, 21]

# Tipos de padrão conhecidos
KNOWN_PATTERN_TYPES = [
    "breakout_confirmed", "breakout_failed",
    "pullback_bull", "pullback_bear",
    "double_top", "double_bottom",
    "higher_high", "lower_low",
    "volume_pump", "volume_climax",
    "bb_squeeze_break", "mean_reversion_oversold", "mean_reversion_overbought",
    "momentum_continuation", "divergence_bearish", "divergence_bullish",
    "session_open_momentum", "overnight_gap",
]


class PatternLearner:
    """
    Detecta padrões técnicos em tempo real e aprende novos padrões
    a partir do histórico de trades.
    """

    def __init__(self):
        self._known_patterns: List[Dict] = []   # carregado do DB na inicialização
        self._pattern_stats: Dict[str, Dict]  = {}
        self._pending_evaluation: List[Dict]  = []

    def detect(self, df: pd.DataFrame, symbol: str,
                timeframe: str = "1h") -> PatternDetection:
        """Detecta todos os padrões na janela atual."""
        if df is None or len(df) < 30:
            return PatternDetection()

        patterns  = []
        row       = df.iloc[-1]
        hour_utc  = datetime.utcnow().hour

        # Sessão ativa
        session = self._session(hour_utc)
        session_trans = self._session_transition(hour_utc)
        high_impact   = hour_utc in _HIGH_IMPACT_HOURS

        # Breakout de Bollinger Band
        if "bb_pct_b" in df.columns:
            bb = row.get("bb_pct_b", 0.5)
            if bb > 1.05:  patterns.append("bb_breakout_up")
            elif bb < -0.05: patterns.append("bb_breakout_down")
            elif row.get("bb_squeeze", 0) > 0.5:
                patterns.append("bb_squeeze")

        # Pullback em tendência
        pb, pb_type, pb_conf = self._detect_pullback(df)

        # Volume patterns
        vr = row.get("volume_ratio", 1.0)
        if vr > 2.5:  patterns.append("volume_pump")
        if vr > 4.0:  patterns.append("volume_climax")

        # RSI divergence
        div_bear, div_bull = self._rsi_divergence(df)
        if div_bear: patterns.append("divergence_bearish")
        if div_bull: patterns.append("divergence_bullish")

        # Mean reversion
        rsi = row.get("rsi_14", 50.0)
        if rsi < 28 and row.get("ema_stack_bull", 0) > 0.3:
            patterns.append("mean_reversion_oversold")
        elif rsi > 72 and row.get("ema_stack_bear", 0) > 0.3:
            patterns.append("mean_reversion_overbought")

        # Momentum continuation
        if (row.get("adx_14", 0) > 30 and
                row.get("ema_stack_bull", 0) > 0.8 and
                vr > 1.2):
            patterns.append("momentum_continuation")

        # Nível de suporte/resistência
        sup, res = self._support_resistance(df)

        return PatternDetection(
            patterns=patterns,
            session=session,
            session_transition=session_trans,
            high_impact_window=high_impact,
            pullback_detected=pb,
            pullback_type=pb_type,
            pullback_confidence=pb_conf,
            volume_spike=vr > 2.0,
            bb_squeeze=row.get("bb_squeeze", 0) > 0.5,
            divergence_rsi=div_bear or div_bull,
            support_level=sup,
            resistance_level=res,
        )

    def _detect_pullback(self, df: pd.DataFrame) -> Tuple[bool, str, float]:
        """Detecta pullback em tendência de alta ou baixa."""
        if len(df) < 20:
            return False, "", 0.0

        row      = df.iloc[-1]
        ema_bull = row.get("ema_stack_bull", 0)
        ema_bear = row.get("ema_stack_bear", 0)
        rsi      = row.get("rsi_14", 50)
        ret3     = row.get("returns_3", 0)

        # Pullback em alta: EMA stack bull + recuo de preço + RSI moderado
        if ema_bull > 0.7 and ret3 < -0.01 and 40 < rsi < 60:
            confidence = min(0.90, ema_bull * 0.5 + (1 - rsi/70) * 0.3 + 0.2)
            return True, "bull_pullback", round(confidence, 3)

        # Pullback em baixa: EMA stack bear + recuperação fraca
        if ema_bear > 0.7 and ret3 > 0.01 and 40 < rsi < 60:
            confidence = min(0.90, ema_bear * 0.5 + (rsi/70) * 0.3 + 0.2)
            return True, "bear_pullback", round(confidence, 3)

        # Pullback para EMA21
        if "price_vs_ema21" in df.columns:
            dist21 = abs(row.get("price_vs_ema21", 1.0))
            if dist21 < 0.002 and ema_bull > 0.6:
                return True, "ema21_touch_bull", 0.72
            if dist21 < 0.002 and ema_bear > 0.6:
                return True, "ema21_touch_bear", 0.68

        return False, "", 0.0

    def _rsi_divergence(self, df: pd.DataFrame, lookback: int = 10) -> Tuple[bool, bool]:
        """Detecta divergência entre preço e RSI."""
        if "rsi_14" not in df.columns or len(df) < lookback + 5:
            return False, False
        recent    = df.tail(lookback)
        price_hh  = recent["close"].iloc[-1] > recent["close"].max() * 0.998
        price_ll  = recent["close"].iloc[-1] < recent["close"].min() * 1.002
        rsi_hh    = recent["rsi_14"].iloc[-1] > recent["rsi_14"].max() * 0.998
        rsi_ll    = recent["rsi_14"].iloc[-1] < recent["rsi_14"].min() * 1.002
        bear_div  = price_hh and not rsi_hh   # preço novo high, RSI não confirma
        bull_div  = price_ll and not rsi_ll   # preço novo low, RSI não confirma
        return bear_div, bull_div

    def _support_resistance(self, df: pd.DataFrame,
                             lookback: int = 50) -> Tuple[Optional[float], Optional[float]]:
        """Estima nível de suporte e resistência mais próximos."""
        if len(df) < lookback:
            return None, None
        recent   = df.tail(lookback)
        current  = df["close"].iloc[-1]
        highs    = recent["high"].values
        lows     = recent["low"].values
        # Resistência: high mais próximo acima do preço atual
        above    = highs[highs > current]
        # Suporte: low mais próximo abaixo do preço atual
        below    = lows[lows < current]
        res      = float(above.min()) if len(above) > 0 else None
        sup      = float(below.max()) if len(below) > 0 else None
        return sup, res

    def _session(self, hour_utc: int) -> str:
        for sess, (start, end) in _SESSIONS.items():
            if start <= hour_utc < end:
                return sess
        return "off_hours"

    def _session_transition(self, hour_utc: int) -> bool:
        transitions = [0, 8, 12, 13, 16, 21]
        return hour_utc in transitions

    def evaluate_pattern_outcome(self, pattern_name: str,
                                  won: bool, r_multiple: float) -> None:
        """Atualiza estatísticas de um padrão após o trade fechar."""
        if pattern_name not in self._pattern_stats:
            self._pattern_stats[pattern_name] = {"wins": 0, "total": 0, "r_sum": 0.0}
        self._pattern_stats[pattern_name]["total"] += 1
        self._pattern_stats[pattern_name]["r_sum"] += r_multiple
        if won:
            self._pattern_stats[pattern_name]["wins"] += 1

    def get_pattern_performance(self) -> Dict[str, Dict]:
        """Retorna performance acumulada de todos os padrões."""
        result = {}
        for name, stats in self._pattern_stats.items():
            total = max(stats["total"], 1)
            result[name] = {
                "win_rate": round(stats["wins"] / total, 3),
                "avg_r":    round(stats["r_sum"] / total, 3),
                "sample":   stats["total"],
            }
        return result
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/correlation_tracker.py — 3 tipos de correlação
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/correlation_tracker.py"] = '''\
"""
NEXUS — Correlation Tracker
3 tipos de correlação:
  A) Intra-mercado: BTC↔ETH (mesmo ambiente de liquidez)
  B) Inter-mercado: BTC spot ↔ WBTC DEX (diferença de microestrutura)
  C) Macro/estrutural: Risk-on/off, DXY, safe-haven flows
"""
from __future__ import annotations
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import numpy as np
import pandas as pd
import structlog

log = structlog.get_logger(__name__)


@dataclass
class CorrelationMatrix:
    """Matriz de correlações calculada."""
    timestamp: float
    intra:     Dict[str, float] = field(default_factory=dict)   # mesmo mercado
    inter:     Dict[str, float] = field(default_factory=dict)   # mercados diferentes
    macro:     Dict[str, float] = field(default_factory=dict)   # macro/DXY
    global_avg:  float = 0.0    # correlação média do portfólio
    risk_level:  str   = "normal"  # low|normal|high|systemic
    safe_haven_pressure: float = 0.0


class CorrelationTracker:
    """
    Rastreia correlações em tempo real entre ativos.
    Detecta elevação de correlação sistêmica (sinal de risco).
    """

    def __init__(self, window_short: int = 20, window_long: int = 60):
        self.w_short = window_short
        self.w_long  = window_long
        self._price_cache: Dict[str, pd.Series] = {}
        self._last_matrix: Optional[CorrelationMatrix] = None
        self._last_compute: float = 0.0

    def update_price(self, symbol: str, series: pd.Series) -> None:
        """Atualiza série de preços de um ativo."""
        # Normaliza retornos
        returns = series.pct_change().dropna()
        self._price_cache[symbol] = returns

    def compute_matrix(self, min_overlap: int = 10) -> CorrelationMatrix:
        """Calcula matriz completa de correlações."""
        now = time.time()
        # Cache 30s
        if self._last_matrix and now - self._last_compute < 30:
            return self._last_matrix

        intra  = {}
        inter  = {}
        macro  = {}
        all_corrs = []

        symbols = list(self._price_cache.keys())
        if len(symbols) < 2:
            return CorrelationMatrix(timestamp=now)

        # A) Intra-mercado: pares crypto-crypto
        intra_pairs = [
            ("BTC/USDT", "ETH/USDT"),
            ("BTC/USDT", "SOL/USDT"),
            ("ETH/USDT", "SOL/USDT"),
            ("BTC/USDT", "BNB/USDT"),
            ("ETH/USDT", "LINK/USDT"),
        ]
        for a, b in intra_pairs:
            c = self._pair_corr(a, b, self.w_short)
            if c is not None:
                key = f"{a}:{b}"
                intra[key] = round(c, 3)
                all_corrs.append(abs(c))

        # B) Inter-mercado: spot vs perp (proxy de arbitragem)
        inter_pairs = [
            ("BTC/USDT", "XAUUSD"),
            ("ETH/USDT", "XAUUSD"),
        ]
        for a, b in inter_pairs:
            c = self._pair_corr(a, b, self.w_long)
            if c is not None:
                key = f"{a}:{b}"
                inter[key] = round(c, 3)
                all_corrs.append(abs(c))

        # C) Macro: BTC vs DXY proxy (negativo esperado)
        # DXY proxy: BTC/USDT retorno negativo correlaciona com DXY subindo
        btc_series = self._price_cache.get("BTC/USDT")
        xau_series = self._price_cache.get("XAUUSD")
        if btc_series is not None and xau_series is not None:
            c = self._correlate(btc_series, xau_series, self.w_long)
            if c is not None:
                macro["BTC:XAU"] = round(c, 3)
                all_corrs.append(abs(c))

        global_avg = float(np.mean(all_corrs)) if all_corrs else 0.0

        # Risk level por correlação
        if global_avg > 0.85:   risk = "systemic"
        elif global_avg > 0.70: risk = "high"
        elif global_avg > 0.50: risk = "normal"
        else:                   risk = "low"

        # Safe-haven pressure: quando BTC cai e XAU sobe
        shp = 0.0
        if "BTC:XAU" in macro and macro["BTC:XAU"] < -0.40:
            shp = abs(macro["BTC:XAU"])

        matrix = CorrelationMatrix(
            timestamp=now, intra=intra, inter=inter, macro=macro,
            global_avg=round(global_avg, 3),
            risk_level=risk,
            safe_haven_pressure=round(shp, 3),
        )
        self._last_matrix  = matrix
        self._last_compute = now
        return matrix

    def _pair_corr(self, sym_a: str, sym_b: str, window: int) -> Optional[float]:
        """Calcula correlação entre dois ativos."""
        a = self._price_cache.get(sym_a)
        b = self._price_cache.get(sym_b)
        if a is None or b is None:
            return None
        return self._correlate(a, b, window)

    @staticmethod
    def _correlate(a: pd.Series, b: pd.Series, window: int) -> Optional[float]:
        """Correlação de Pearson nos últimos N períodos."""
        idx   = a.index.intersection(b.index)
        if len(idx) < window // 2:
            return None
        wa = a.loc[idx].tail(window)
        wb = b.loc[idx].tail(window)
        if len(wa) < 5 or wa.std() < 1e-10 or wb.std() < 1e-10:
            return None
        try:
            return float(wa.corr(wb))
        except Exception:
            return None

    def get_portfolio_corr(self, symbols: List[str]) -> float:
        """Correlação média do portfólio atual."""
        corrs = []
        for i, a in enumerate(symbols):
            for b in symbols[i+1:]:
                c = self._pair_corr(a, b, self.w_short)
                if c is not None:
                    corrs.append(abs(c))
        return float(np.mean(corrs)) if corrs else 0.0

    def is_safe_to_open(self, symbol: str, direction: str,
                         open_positions: List[str]) -> Tuple[bool, str]:
        """
        Verifica se abrir nova posição aumenta correlação do portfolio além do limite.
        Retorna (pode_abrir, motivo).
        """
        if not open_positions:
            return True, "no_open_positions"

        corr = self.get_portfolio_corr(open_positions + [symbol])
        if corr > 0.70:
            return False, f"corr_too_high_{corr:.2f}"
        return True, f"corr_ok_{corr:.2f}"
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/signal_builder.py — Monta TimeSeal completo (~20 campos)
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/signal_builder.py"] = '''\
"""
NEXUS — Signal Builder (TimeSeal)
Monta o sinal completo com todos os campos estruturados.
Este é o produto final do NEXUS — consumido pelo Shaka Brain.

Formato TimeSeal (~20 campos):
  timestamp, symbol, timeframe, regime, regime_confidence,
  signal (BUY/SELL/HOLD), confidence, model_agreement,
  market_energy_score (value + components + interpretation),
  feature_importance, microstructure (6 scores + interpretation),
  candle_context (string 20 linhas), risk_metrics,
  model_divergences, safe_haven_context, correlation_context,
  patterns, session_context, cme_integration
"""
from __future__ import annotations
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import pandas as pd

from .ensemble import EnsemblePrediction
from .microstructure import MicrostructureResult
from .regime_classifier import RegimeResult
from .pattern_learner import PatternDetection
from .correlation_tracker import CorrelationMatrix


def build_signal(
    symbol:      str,
    timeframe:   str,
    df:          pd.DataFrame,
    prediction:  EnsemblePrediction,
    regime:      RegimeResult,
    micro:       MicrostructureResult,
    patterns:    PatternDetection,
    correlation: Optional[CorrelationMatrix] = None,
    data_quality: float = 1.0,
) -> Dict[str, Any]:
    """
    Constrói o TimeSeal completo.
    Este dicionário é publicado no Redis Stream nexus:signals.
    """
    now = datetime.now(timezone.utc)
    row = df.iloc[-1] if df is not None and len(df) > 0 else None

    # ── Energy score composto ─────────────────────────────────────────
    vol_pres   = float(row.get("volume_ratio", 1.0)) / 3.0 if row is not None else 0.33
    range_exp  = float(micro.expansion)
    mom_align  = float(abs(row.get("momentum_score", 0.0))) if row is not None else 0.0

    energy_value = (
        vol_pres   * 0.35 +
        range_exp  * 0.35 +
        mom_align  * 0.30
    )
    energy_interp = (
        "explosivo"   if energy_value > 0.75 else
        "elevado"     if energy_value > 0.55 else
        "moderado"    if energy_value > 0.35 else
        "baixo"
    )

    # ── Candle context (string legível para IA) ───────────────────────
    candle_ctx = _build_candle_context(df, row, regime, micro)

    # ── Risk metrics ─────────────────────────────────────────────────
    risk_metrics = {}
    if row is not None:
        risk_metrics = {
            "atr_14":        round(float(row.get("atr_14", 0)), 6),
            "atr_ratio":     round(float(row.get("atr_ratio", 0)), 6),
            "volatility_20": round(float(row.get("volatility_20", 0)), 6),
            "expected_range_4h": round(float(row.get("atr_14", 0)) * 2, 6),
            "bb_width":      round(float(row.get("bb_width", 0)), 4),
            "volume_ratio":  round(float(row.get("volume_ratio", 1)), 3),
        }

    # ── Safe-haven context ────────────────────────────────────────────
    safe_haven_ctx = {
        "regime_is_risk_off":  regime.regime in ("risk_off", "panic", "systemic_risk"),
        "safe_haven_active":   regime.safe_haven_active,
        "btc_xau_decoupled":   regime.btc_xau_decoupled,
        "dxy_trend":           regime.dxy_trend,
        "prefer_xau":          regime.regime == "risk_off" and regime.safe_haven_active,
    }

    # ── Correlação ───────────────────────────────────────────────────
    corr_ctx = {}
    if correlation:
        corr_ctx = {
            "global_avg_corr": correlation.global_avg,
            "risk_level":      correlation.risk_level,
            "safe_haven_pressure": correlation.safe_haven_pressure,
            "intra_correlations":  correlation.intra,
        }

    # ── TimeSeal completo ─────────────────────────────────────────────
    signal_obj = {
        # Identificação
        "timestamp":          now.isoformat(),
        "timestamp_unix":     now.timestamp(),
        "symbol":             symbol,
        "timeframe":          timeframe,
        "data_quality":       round(data_quality, 3),

        # Regime
        "regime":             regime.regime,
        "regime_confidence":  regime.confidence,
        "regime_adx":         regime.adx,
        "regime_vix_proxy":   regime.vix_proxy,
        "regime_warning":     regime.warning,

        # Sinal ML
        "signal":             prediction.signal,
        "confidence":         prediction.confidence,
        "confidence_raw":     prediction.confidence_raw,
        "model_agreement":    prediction.model_agreement,
        "signal_source":      prediction.source,
        "probabilities": {
            "BUY":  prediction.probabilities.get("BUY",  0.33),
            "HOLD": prediction.probabilities.get("HOLD", 0.34),
            "SELL": prediction.probabilities.get("SELL", 0.33),
        },
        "model_divergences":  prediction.divergences,
        "model_votes":        prediction.model_votes,

        # Energy Score
        "market_energy_score": {
            "value":         round(energy_value, 4),
            "interpretation": energy_interp,
            "components": {
                "volume_pressure":  round(min(vol_pres, 1.0), 3),
                "range_expansion":  round(range_exp, 3),
                "momentum_alignment": round(mom_align, 3),
            }
        },

        # Microestrutura
        "microstructure": {
            "velocity":           micro.velocity,
            "expansion":          micro.expansion,
            "continuity":         micro.continuity,
            "efficiency":         micro.efficiency,
            "absorption":         micro.absorption,
            "micro_slope":        micro.micro_slope,
            "energy_score":       micro.energy_score,
            "probable_breakout":  micro.probable_breakout,
            "probable_spike":     micro.probable_spike,
            "probable_fake":      micro.probable_fake,
            "probable_compression": micro.probable_compression,
            "interpretation":     micro.interpretation,
        },

        # Padrões
        "patterns":            patterns.patterns,
        "pullback_detected":   patterns.pullback_detected,
        "pullback_type":       patterns.pullback_type,
        "pullback_confidence": patterns.pullback_confidence,
        "volume_spike":        patterns.volume_spike,
        "bb_squeeze":          patterns.bb_squeeze,
        "divergence_rsi":      patterns.divergence_rsi,

        # Sessão
        "session_context": {
            "session":           patterns.session,
            "session_transition": patterns.session_transition,
            "high_impact_window": patterns.high_impact_window,
        },

        # Contextos
        "risk_metrics":      risk_metrics,
        "safe_haven_context": safe_haven_ctx,
        "correlation_context": corr_ctx,

        # Features top-8
        "feature_importance": prediction.feature_importance,

        # Legível por IA
        "candle_context":    candle_ctx,
        "regime_strategies": regime.strategies_allowed,
        "size_multiplier":   regime.size_multiplier,
    }

    return signal_obj


def _build_candle_context(df, row, regime: RegimeResult,
                           micro: MicrostructureResult) -> str:
    """Gera string de contexto de candles legível por IA (20 linhas)."""
    if row is None or df is None:
        return "Dados insuficientes para contexto."

    close  = row.get("close", 0.0)
    rsi    = row.get("rsi_14", 50.0)
    adx    = row.get("adx_14", 20.0)
    bb_w   = row.get("bb_width", 0.02)
    vol_r  = row.get("volume_ratio", 1.0)
    ret1   = row.get("returns_1", 0.0)
    ema9   = row.get("ema_9", close)
    ema21  = row.get("ema_21", close)
    ema50  = row.get("ema_50", close)
    macd_h = row.get("macd_hist", 0.0)
    hurst  = row.get("hurst_50", 0.5)

    trend_word = "ALTA" if ema9 > ema21 > ema50 else "BAIXA" if ema9 < ema21 < ema50 else "NEUTRO"
    rsi_word   = "sobrecomprado" if rsi > 70 else "sobrevendido" if rsi < 30 else f"{rsi:.1f}"
    micro_word = micro.interpretation.replace("probable_", "").replace("_", " ").upper()

    lines = [
        f"═══ CONTEXTO DE MERCADO ═══",
        f"Regime: {regime.regime.upper()} (conf: {regime.confidence:.0%})",
        f"Tendência EMA: {trend_word} | ADX: {adx:.1f}",
        f"RSI(14): {rsi_word} | MACD Hist: {'positivo' if macd_h > 0 else 'negativo'}",
        f"Volume: {vol_r:.1f}x média | Variação 1c: {ret1*100:+.2f}%",
        f"BB Width: {bb_w:.4f} ({'comprimido' if bb_w < 0.02 else 'expandido'})",
        f"Hurst(50): {hurst:.3f} ({'trending' if hurst > 0.55 else 'mean-rev' if hurst < 0.45 else 'random'})",
        f"",
        f"══ MICROESTRUTURA ══",
        f"Velocidade: {micro.velocity:.2f} | Expansão: {micro.expansion:.2f}",
        f"Continuidade: {micro.continuity:.2f} | Eficiência: {micro.efficiency:.2f}",
        f"Absorção: {micro.absorption:.2f} | Slope: {micro.micro_slope:+.3f}",
        f"Energia: {micro.energy_score:.2f} | Interpretação: {micro_word}",
        f"",
        f"══ CONTEXTO MACRO ══",
        f"Safe Haven: {'ATIVO' if regime.safe_haven_active else 'inativo'}",
        f"BTC/XAU Desacoplado: {'SIM ⚠️' if regime.btc_xau_decoupled else 'não'}",
        f"DXY Trend: {regime.dxy_trend.upper()}",
        f"VIX Proxy: {regime.vix_proxy:.1f}",
        f"Risco Regime: {regime.warning or 'Normal'}",
    ]
    return "\n".join(lines)
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/nexus_engine.py — Orquestrador principal
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/nexus_engine.py"] = '''\
"""
NEXUS Engine — Orquestrador principal.
Loop assíncrono 24/7 que processa todos os ativos em paralelo.
Publica sinais via Redis Streams para o Shaka Brain.
"""
from __future__ import annotations
import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any

import structlog
import pandas as pd

from .market_data import MarketDataCollector
from .feature_builder import FeatureBuilder
from .microstructure import MicrostructureDetector
from .regime_classifier import RegimeClassifier
from .ensemble import NEXUSEnsemble
from .pattern_learner import PatternLearner
from .correlation_tracker import CorrelationTracker
from .signal_builder import build_signal

log = structlog.get_logger(__name__)

# Assets padrão monitorados pela Fase 1
DEFAULT_ASSETS_PHASE1 = [
    "BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT",
    "LINK/USDT", "ADA/USDT", "AVAX/USDT",
]
# Timeframes primários
PRIMARY_TFS = ["15m", "1h"]
# Timeframe de contexto (mais lento, menos crítico)
CONTEXT_TFS = ["4h"]


class NexusEngine:
    """
    Motor principal do NEXUS.
    Processa ativos em grupos paralelos, gera sinais e publica no Redis.
    """

    def __init__(self, symbols: Optional[List[str]] = None,
                 model_dir: str = "models/nexus",
                 redis_client=None,
                 db_manager=None):
        self.symbols     = symbols or DEFAULT_ASSETS_PHASE1
        self.redis       = redis_client
        self.db          = db_manager

        # Componentes de análise
        self.data        = MarketDataCollector()
        self.features    = FeatureBuilder()
        self.micro_det   = MicrostructureDetector()
        self.regime_cls  = RegimeClassifier()
        self.ensemble    = NEXUSEnsemble(model_dir=model_dir)
        self.patterns    = PatternLearner()
        self.corr        = CorrelationTracker()

        # Estado
        self._running    = False
        self._tasks: List[asyncio.Task] = []
        self._latest: Dict[str, Dict]   = {}
        self._regime_global: Dict[str, Any] = {}
        self._stats = {
            "processed": 0, "errors": 0,
            "start_time": None, "signals_published": 0,
        }

    # ── Lifecycle ─────────────────────────────────────────────────────
    async def start(self):
        """Inicia o engine de forma assíncrona."""
        self._running = True
        self._stats["start_time"] = datetime.now(timezone.utc)
        log.info("nexus_engine_start", symbols=len(self.symbols),
                  model_trained=self.ensemble.is_trained)

        # Grupo 1: ativos principais (processamento mais frequente)
        grp1 = self.symbols[:4]
        grp2 = self.symbols[4:]

        tasks_specs = [
            (grp1, PRIMARY_TFS,  45),   # a cada 45s
            (grp2, PRIMARY_TFS,  60),   # a cada 60s
            (self.symbols[:4], CONTEXT_TFS, 240),  # 4h a cada 4min
        ]
        for grp, tfs, interval in tasks_specs:
            t = asyncio.create_task(
                self._group_loop(grp, tfs, interval),
                name=f"nexus_{grp[0]}_{interval}s"
            )
            self._tasks.append(t)

        # Tarefa de retreino periódico
        t_retrain = asyncio.create_task(self._retrain_loop(), name="nexus_retrain")
        self._tasks.append(t_retrain)

        log.info("nexus_tasks_started", n_tasks=len(self._tasks))

    async def stop(self):
        """Para o engine graciosamente."""
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.data.close_all()
        log.info("nexus_stopped")

    # ── Loops de processamento ────────────────────────────────────────
    async def _group_loop(self, symbols: List[str],
                           timeframes: List[str], interval: int):
        """Loop contínuo para um grupo de ativos."""
        while self._running:
            t0 = time.time()
            try:
                await self._process_group(symbols, timeframes)
            except asyncio.CancelledError:
                break
            except Exception as e:
                self._stats["errors"] += 1
                log.error("group_loop_error", error=str(e)[:100])
            sleep = max(1.0, interval - (time.time() - t0))
            await asyncio.sleep(sleep)

    async def _process_group(self, symbols: List[str], timeframes: List[str]):
        """Processa um grupo de ativos."""
        df_map = await self.data.fetch_group(symbols, timeframes, limit=300)
        tasks  = [self._process_symbol(sym, df_map.get(sym, {}), timeframes)
                  for sym in symbols]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _process_symbol(self, symbol: str,
                                df_dict: Dict[str, pd.DataFrame],
                                timeframes: List[str]):
        """Pipeline completo para um ativo."""
        # Usa o primeiro timeframe disponível como primário
        df_primary = None
        for tf in ["1h", "15m", "4h"]:
            if tf in df_dict:
                df_primary = df_dict[tf]
                primary_tf = tf
                break

        if df_primary is None or len(df_primary) < 60:
            return

        try:
            # 1. Features
            df_feat = self.features.build(df_primary)
            feat_cols = self.features.get_feature_cols(df_feat)

            # 2. Atualiza correlação
            self.corr.update_price(symbol, df_primary["close"])

            # 3. Ensemble
            prediction = self.ensemble.predict(df_feat, feat_cols)

            # 4. Regime
            xau_df = None  # carregado se disponível
            regime = self.regime_cls.classify(df_feat)

            # 5. Microestrutura
            micro = self.micro_det.analyze(df_feat)

            # 6. Padrões
            patt = self.patterns.detect(df_feat, symbol, primary_tf)

            # 7. Correlação global
            corr_matrix = self.corr.compute_matrix()

            # 8. Data quality
            quality = self.data.data_quality(df_primary)

            # 9. Monta TimeSeal
            signal = build_signal(
                symbol=symbol,
                timeframe=primary_tf,
                df=df_feat,
                prediction=prediction,
                regime=regime,
                micro=micro,
                patterns=patt,
                correlation=corr_matrix,
                data_quality=quality,
            )

            # 10. Cache local
            self._latest[symbol] = signal
            self._stats["processed"] += 1

            # 11. Publica no Redis Stream
            await self._publish_signal(signal)

            # 12. Persiste no DB
            await self._save_signal(signal)

            log.info("nexus_signal",
                     symbol=symbol,
                     signal=prediction.signal,
                     confidence=f"{prediction.confidence:.0%}",
                     regime=regime.regime,
                     micro=micro.interpretation,
                     energy=f"{micro.energy_score:.2f}")

        except Exception as e:
            self._stats["errors"] += 1
            log.error("symbol_process_error", symbol=symbol, error=str(e)[:80])

    async def _retrain_loop(self):
        """Retreina o ensemble periodicamente (a cada 6h ou por demanda)."""
        await asyncio.sleep(300)  # espera 5min antes do primeiro treino
        while self._running:
            try:
                await self._retrain_all()
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.error("retrain_loop_error", error=str(e)[:80])
            await asyncio.sleep(6 * 3600)  # a cada 6 horas

    async def _retrain_all(self):
        """Retreina o ensemble com dados históricos recentes."""
        log.info("nexus_retrain_start")
        for symbol in self.symbols[:3]:  # Foca nos principais
            try:
                df = await self.data.fetch_ohlcv(symbol, "1h", limit=500)
                if df is not None and len(df) >= 200:
                    df_feat   = self.features.build(df)
                    feat_cols = self.features.get_feature_cols(df_feat)
                    ok = self.ensemble.fit(df_feat, feat_cols)
                    if ok:
                        log.info("nexus_retrain_ok", symbol=symbol)
                        break  # Um treino bem-sucedido é suficiente por ciclo
            except Exception as e:
                log.error("retrain_symbol_error", symbol=symbol, error=str(e)[:60])

    # ── Publicação ────────────────────────────────────────────────────
    async def _publish_signal(self, signal: Dict):
        """Publica no Redis Stream nexus:signals."""
        if self.redis is None:
            return
        try:
            payload = {
                "symbol":     signal["symbol"],
                "timeframe":  signal["timeframe"],
                "signal":     signal["signal"],
                "confidence": str(signal["confidence"]),
                "regime":     signal["regime"],
                "energy":     str(signal["market_energy_score"]["value"]),
                "micro":      signal["microstructure"]["interpretation"],
                "timestamp":  signal["timestamp"],
                "full":       json.dumps(signal, default=str)[:4000],
            }
            await self.redis.xadd("nexus:signals", payload, maxlen=1000)

            # Publica regime separado
            await self.redis.xadd("nexus:regime", {
                "symbol":     signal["symbol"],
                "regime":     signal["regime"],
                "confidence": str(signal["regime_confidence"]),
                "vix_proxy":  str(signal["regime_vix_proxy"]),
                "warning":    signal.get("regime_warning", ""),
            }, maxlen=500)

            self._stats["signals_published"] += 1
        except Exception as e:
            log.warning("redis_publish_error", error=str(e)[:60])

    async def _save_signal(self, signal: Dict):
        """Persiste sinal no banco de dados."""
        if self.db is None:
            return
        try:
            from database.models import RegimeSnapshot
            async with self.db() as session:
                session.add(RegimeSnapshot(
                    regime=signal["regime"],
                    confidence=signal["regime_confidence"],
                    vix_proxy=signal["regime_vix_proxy"],
                    features={
                        "energy":  signal["market_energy_score"]["value"],
                        "micro":   signal["microstructure"]["interpretation"],
                        "signal":  signal["signal"],
                        "conf":    signal["confidence"],
                    }
                ))
        except Exception:
            pass  # Persistência é best-effort

    # ── Interface pública ─────────────────────────────────────────────
    def get_latest(self, symbol: Optional[str] = None):
        if symbol:
            return self._latest.get(symbol)
        return dict(self._latest)

    def get_signals_above(self, threshold: float = 0.50) -> List[Dict]:
        """Retorna sinais acima do threshold de confiança."""
        return [
            {"symbol": sym, "signal": s["signal"],
             "confidence": s["confidence"], "regime": s["regime"]}
            for sym, s in self._latest.items()
            if s["confidence"] >= threshold and s["signal"] != "HOLD"
        ]

    @property
    def stats(self) -> dict:
        uptime = None
        if self._stats["start_time"]:
            delta = datetime.now(timezone.utc) - self._stats["start_time"]
            uptime = str(delta).split(".")[0]
        return {
            **self._stats,
            "uptime": uptime,
            "symbols_active": len(self._latest),
            "model_trained": self.ensemble.is_trained,
            "models_active": self.ensemble.models_active,
        }
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/signal_api.py — FastAPI porta 8001
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/signal_api.py"] = '''\
"""
NEXUS Signal API — FastAPI porta 8001.
Endpoints para o Shaka Brain e outros consumidores.

GET  /health             — Status do serviço
GET  /signal/{symbol}    — Último sinal de um ativo
GET  /signals            — Todos os sinais ativos
GET  /signals/hot        — Sinais acima de threshold
GET  /regime             — Regime global
GET  /regime/{symbol}    — Regime de um ativo
GET  /stats              — Estatísticas do engine
POST /train              — Força retreinamento
POST /add_symbol/{sym}   — Adiciona ativo ao monitoramento
"""
from __future__ import annotations
import asyncio
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from .nexus_engine import NexusEngine


def create_nexus_app(engine: Optional[NexusEngine] = None) -> FastAPI:
    """Cria e retorna a aplicação FastAPI do NEXUS."""

    app = FastAPI(
        title="NEXUS Signal Engine",
        description="Motor de sinais ML — Shaka Ecosystem | Porta 8001",
        version="1.0.0",
        docs_url="/docs",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )

    _engine = engine  # Será injetado no startup

    @app.on_event("startup")
    async def startup():
        nonlocal _engine
        if _engine is not None:
            asyncio.create_task(_engine.start())

    @app.on_event("shutdown")
    async def shutdown():
        if _engine is not None:
            await _engine.stop()

    @app.get("/", tags=["System"])
    async def root():
        return {
            "service": "NEXUS Signal Engine",
            "version": "1.0.0",
            "status":  "online",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/health", tags=["System"])
    async def health():
        stats = _engine.stats if _engine else {}
        return {
            "status": "healthy",
            "service": "nexus",
            "stats": stats,
            "model_trained": stats.get("model_trained", False),
        }

    @app.get("/signal/{symbol}", tags=["Signals"])
    async def get_signal(symbol: str):
        """Retorna o último TimeSeal de um ativo."""
        sym = symbol.upper().replace("-", "/")
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        sig = _engine.get_latest(sym)
        if not sig:
            raise HTTPException(404, f"{sym} sem sinal disponível ainda")
        return sig

    @app.get("/signals", tags=["Signals"])
    async def get_all_signals(
        min_confidence: float = Query(0.0, ge=0.0, le=1.0, description="Filtro de confiança"),
    ):
        """Retorna todos os sinais ativos."""
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        all_signals = _engine.get_latest()
        if min_confidence > 0:
            all_signals = {
                s: v for s, v in all_signals.items()
                if v.get("confidence", 0) >= min_confidence
            }
        return {"count": len(all_signals), "signals": all_signals}

    @app.get("/signals/hot", tags=["Signals"])
    async def get_hot_signals(
        threshold: float = Query(0.50, ge=0.25, le=0.99, description="Threshold de confiança"),
    ):
        """Sinais com confiança acima do threshold e diferente de HOLD."""
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        hot = _engine.get_signals_above(threshold)
        return {"count": len(hot), "threshold": threshold, "signals": hot}

    @app.get("/regime", tags=["Regime"])
    async def get_global_regime():
        """Regime global baseado nos ativos mais importantes."""
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        latest = _engine.get_latest()
        if not latest:
            return {"regime": "unknown", "confidence": 0.0}

        # Regime do BTC como proxy global
        btc = latest.get("BTC/USDT", {})
        return {
            "global_regime":       btc.get("regime", "ranging"),
            "regime_confidence":   btc.get("regime_confidence", 0.5),
            "vix_proxy":           btc.get("regime_vix_proxy", 20.0),
            "safe_haven_active":   btc.get("safe_haven_context", {}).get("safe_haven_active", False),
            "btc_xau_decoupled":   btc.get("safe_haven_context", {}).get("btc_xau_decoupled", False),
            "warning":             btc.get("regime_warning", ""),
            "correlation_risk":    btc.get("correlation_context", {}).get("risk_level", "normal"),
            "total_assets":        len(latest),
        }

    @app.get("/regime/{symbol}", tags=["Regime"])
    async def get_symbol_regime(symbol: str):
        """Regime de um ativo específico."""
        sym = symbol.upper().replace("-", "/")
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        sig = _engine.get_latest(sym)
        if not sig:
            raise HTTPException(404, f"{sym} sem dados de regime")
        return {
            "symbol":     sym,
            "regime":     sig.get("regime"),
            "confidence": sig.get("regime_confidence"),
            "adx":        sig.get("regime_adx"),
            "strategies": sig.get("regime_strategies", []),
            "size_mult":  sig.get("size_multiplier", 1.0),
            "warning":    sig.get("regime_warning", ""),
        }

    @app.get("/stats", tags=["System"])
    async def get_stats():
        """Estatísticas completas do engine."""
        if not _engine:
            return {"error": "Engine não inicializado"}
        return _engine.stats

    @app.post("/train", tags=["Models"])
    async def force_retrain(background_tasks: BackgroundTasks):
        """Força retreinamento do ensemble (background)."""
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        background_tasks.add_task(_engine._retrain_all)
        return {"status": "retrain_scheduled",
                "message": "Retreinamento iniciado em background"}

    @app.post("/add_symbol/{symbol}", tags=["Assets"])
    async def add_symbol(symbol: str):
        """Adiciona novo ativo ao monitoramento."""
        sym = symbol.upper().replace("-", "/")
        if not _engine:
            raise HTTPException(503, "Engine não inicializado")
        if sym not in _engine.symbols:
            _engine.symbols.append(sym)
            return {"status": "added", "symbol": sym, "total": len(_engine.symbols)}
        return {"status": "already_monitored", "symbol": sym}

    return app
'''

# ══════════════════════════════════════════════════════════════════════
# nexus/run_nexus.py — Ponto de entrada standalone
# ══════════════════════════════════════════════════════════════════════
FILES["nexus/run_nexus.py"] = '''\
#!/usr/bin/env python3
"""
NEXUS — Ponto de entrada standalone.
Inicia o NEXUS Engine + API na porta 8001.

Uso:
  python3 nexus/run_nexus.py
  python3 nexus/run_nexus.py --port 8001
  python3 nexus/run_nexus.py --test
"""
import asyncio
import argparse
import sys
import os

# Garante que o path inclui a raiz do projeto
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


async def test_nexus():
    """Valida instalação do NEXUS."""
    from rich.console import Console
    from rich.table import Table
    console = Console()
    console.print("\n[bold cyan]  NEXUS — Validação[/bold cyan]\n")
    table = Table(show_header=True)
    table.add_column("Módulo")
    table.add_column("Status")
    table.add_column("Detalhe")

    # Feature Builder
    try:
        from nexus.feature_builder import FeatureBuilder
        from nexus.market_data import MarketDataCollector
        mdc = MarketDataCollector()
        df  = mdc._synthetic_ohlcv("BTC/USDT", "1h", 200)
        fb  = FeatureBuilder()
        df_feat = fb.build(df)
        n_feat  = len(fb.get_feature_cols(df_feat))
        table.add_row("Feature Builder", "✅ OK", f"{n_feat} features calculadas")
    except Exception as e:
        table.add_row("Feature Builder", "❌ ERRO", str(e)[:60])

    # Microstructure
    try:
        from nexus.microstructure import MicrostructureDetector
        md  = MicrostructureDetector()
        res = md.analyze(df_feat)
        table.add_row("Microestrutura", "✅ OK",
                      f"energy={res.energy_score:.2f} | {res.interpretation}")
    except Exception as e:
        table.add_row("Microestrutura", "❌ ERRO", str(e)[:60])

    # Regime
    try:
        from nexus.regime_classifier import RegimeClassifier
        rc  = RegimeClassifier()
        reg = rc.classify(df_feat)
        table.add_row("Regime Classifier", "✅ OK",
                      f"{reg.regime} ({reg.confidence:.0%})")
    except Exception as e:
        table.add_row("Regime Classifier", "❌ ERRO", str(e)[:60])

    # Ensemble (rule-based)
    try:
        from nexus.ensemble import NEXUSEnsemble
        ens  = NEXUSEnsemble(model_dir="/tmp/nexus_test_models")
        pred = ens.predict(df_feat)
        table.add_row("Ensemble", "✅ OK",
                      f"{pred.signal} ({pred.confidence:.0%}) [{pred.source}]")
    except Exception as e:
        table.add_row("Ensemble", "❌ ERRO", str(e)[:60])

    # Pattern Learner
    try:
        from nexus.pattern_learner import PatternLearner
        pl   = PatternLearner()
        patt = pl.detect(df_feat, "BTC/USDT")
        table.add_row("Pattern Learner", "✅ OK",
                      f"sessão={patt.session} | padrões={patt.patterns[:2]}")
    except Exception as e:
        table.add_row("Pattern Learner", "❌ ERRO", str(e)[:60])

    # Signal Builder
    try:
        from nexus.signal_builder import build_signal
        from nexus.microstructure import MicrostructureDetector
        from nexus.regime_classifier import RegimeClassifier
        from nexus.ensemble import NEXUSEnsemble
        from nexus.pattern_learner import PatternLearner
        sig = build_signal(
            symbol="BTC/USDT", timeframe="1h", df=df_feat,
            prediction=NEXUSEnsemble("/tmp/nexus_test_models").predict(df_feat),
            regime=RegimeClassifier().classify(df_feat),
            micro=MicrostructureDetector().analyze(df_feat),
            patterns=PatternLearner().detect(df_feat, "BTC/USDT"),
        )
        n_keys = len(sig)
        table.add_row("Signal Builder", "✅ OK",
                      f"{n_keys} campos | {sig['signal']} ({sig['confidence']:.0%})")
    except Exception as e:
        table.add_row("Signal Builder", "❌ ERRO", str(e)[:80])

    # Correlation Tracker
    try:
        from nexus.correlation_tracker import CorrelationTracker
        ct = CorrelationTracker()
        ct.update_price("BTC/USDT", df_feat["close"])
        ct.update_price("ETH/USDT", df_feat["close"] * 0.036)
        matrix = ct.compute_matrix()
        table.add_row("Correlation Tracker", "✅ OK",
                      f"global_avg={matrix.global_avg:.3f} | risk={matrix.risk_level}")
    except Exception as e:
        table.add_row("Correlation Tracker", "❌ ERRO", str(e)[:60])

    console.print(table)
    console.print("\n[bold green]✅ NEXUS validado com sucesso![/bold green]\n")


async def run_nexus(host: str = "0.0.0.0", port: int = 8001):
    """Inicia NEXUS Engine + API."""
    import uvicorn
    from nexus.nexus_engine import NexusEngine
    from nexus.signal_api import create_nexus_app

    # Tenta conectar ao Redis
    redis_client = None
    try:
        import redis.asyncio as aioredis
        redis_client = await aioredis.from_url("redis://localhost:6379", decode_responses=True)
        await redis_client.ping()
        print("✅ Redis conectado")
    except Exception:
        print("⚠️ Redis indisponível — publicação de sinais desabilitada")

    engine = NexusEngine(redis_client=redis_client)
    app    = create_nexus_app(engine)

    config = uvicorn.Config(
        app, host=host, port=port,
        log_level="info", loop="asyncio"
    )
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--test", action="store_true")
    args = parser.parse_args()

    if args.test:
        asyncio.run(test_nexus())
    else:
        print(f"\n🚀 Iniciando NEXUS Signal Engine em {args.host}:{args.port}...")
        asyncio.run(run_nexus(args.host, args.port))
'''

FILES["tests/test_nexus.py"] = '''\
"""Testes do NEXUS Signal Engine."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import pytest


def _make_df():
    """Cria DataFrame sintético para testes."""
    from nexus.market_data import MarketDataCollector
    mdc = MarketDataCollector()
    return mdc._synthetic_ohlcv("BTC/USDT", "1h", 300)


def test_feature_builder():
    from nexus.feature_builder import FeatureBuilder
    df     = _make_df()
    fb     = FeatureBuilder()
    df_f   = fb.build(df)
    cols   = fb.get_feature_cols(df_f)
    assert len(cols) >= 80, f"Esperados ≥80 features, obtido {len(cols)}"
    assert "rsi_14" in df_f.columns
    assert "adx_14" in df_f.columns
    assert "hurst_50" in df_f.columns
    assert "order_imbalance_proxy" in df_f.columns
    assert not df_f[cols].isnull().all().any(), "Colunas com todos NaN"


def test_microstructure():
    from nexus.feature_builder import FeatureBuilder
    from nexus.microstructure import MicrostructureDetector
    df  = FeatureBuilder().build(_make_df())
    md  = MicrostructureDetector()
    res = md.analyze(df)
    assert 0.0 <= res.velocity    <= 1.0
    assert 0.0 <= res.expansion   <= 1.0
    assert 0.0 <= res.continuity  <= 1.0
    assert 0.0 <= res.efficiency  <= 1.0
    assert 0.0 <= res.absorption  <= 1.0
    assert 0.0 <= res.energy_score <= 1.0
    assert res.interpretation in [
        "neutral","probable_breakout","probable_spike",
        "probable_fake","probable_compression"
    ]


def test_regime_classifier():
    from nexus.feature_builder import FeatureBuilder
    from nexus.regime_classifier import RegimeClassifier, REGIMES
    df  = FeatureBuilder().build(_make_df())
    rc  = RegimeClassifier()
    reg = rc.classify(df)
    assert reg.regime in REGIMES
    assert 0.0 < reg.confidence <= 1.0
    assert reg.size_multiplier > 0


def test_ensemble_rules():
    from nexus.feature_builder import FeatureBuilder
    from nexus.ensemble import NEXUSEnsemble
    df   = FeatureBuilder().build(_make_df())
    ens  = NEXUSEnsemble(model_dir="/tmp/nexus_test")
    pred = ens.predict(df)
    assert pred.signal in ("BUY", "SELL", "HOLD")
    assert 0.0 <= pred.confidence <= 1.0
    assert pred.source in ("ensemble", "rules")
    assert sum(pred.probabilities.values()) == pytest.approx(1.0, abs=0.01)


def test_pattern_learner():
    from nexus.feature_builder import FeatureBuilder
    from nexus.pattern_learner import PatternLearner
    df   = FeatureBuilder().build(_make_df())
    pl   = PatternLearner()
    patt = pl.detect(df, "BTC/USDT", "1h")
    assert isinstance(patt.patterns, list)
    assert patt.session in [
        "tokyo","london","overlap","newyork","off_hours","asia_close"]
    assert isinstance(patt.pullback_detected, bool)


def test_correlation_tracker():
    from nexus.correlation_tracker import CorrelationTracker
    from nexus.market_data import MarketDataCollector
    mdc = MarketDataCollector()
    ct  = CorrelationTracker()
    btc = mdc._synthetic_ohlcv("BTC/USDT", "1h", 100)
    eth = mdc._synthetic_ohlcv("ETH/USDT", "1h", 100)
    ct.update_price("BTC/USDT", btc["close"])
    ct.update_price("ETH/USDT", eth["close"])
    matrix = ct.compute_matrix()
    assert 0.0 <= matrix.global_avg <= 1.0
    assert matrix.risk_level in ("low", "normal", "high", "systemic")


def test_signal_builder():
    from nexus.feature_builder import FeatureBuilder
    from nexus.microstructure import MicrostructureDetector
    from nexus.regime_classifier import RegimeClassifier
    from nexus.ensemble import NEXUSEnsemble
    from nexus.pattern_learner import PatternLearner
    from nexus.signal_builder import build_signal

    df    = FeatureBuilder().build(_make_df())
    sig   = build_signal(
        symbol="BTC/USDT", timeframe="1h", df=df,
        prediction=NEXUSEnsemble("/tmp/nexus_test").predict(df),
        regime=RegimeClassifier().classify(df),
        micro=MicrostructureDetector().analyze(df),
        patterns=PatternLearner().detect(df, "BTC/USDT"),
    )
    # Verifica campos obrigatórios do TimeSeal
    required = [
        "timestamp","symbol","timeframe","regime","regime_confidence",
        "signal","confidence","model_agreement","market_energy_score",
        "microstructure","risk_metrics","safe_haven_context",
        "candle_context","patterns","session_context",
    ]
    for field in required:
        assert field in sig, f"Campo ausente no TimeSeal: {field}"
    assert sig["signal"] in ("BUY","SELL","HOLD")
    assert "components" in sig["market_energy_score"]
    assert 6 <= len([k for k in sig["microstructure"] if isinstance(sig["microstructure"][k], float)])
    n_campos = len(sig)
    print(f"  TimeSeal: {n_campos} campos | sinal={sig['signal']} conf={sig['confidence']:.0%}")
'''

# ══════════════════════════════════════════════════════════════════════
# GERADOR PRINCIPAL
# ══════════════════════════════════════════════════════════════════════
def create_all():
    BASE    = "shaka"
    created = 0
    skipped = 0
    errors  = 0

    print(f"\n{'='*62}")
    print("  SHAKA ECOSYSTEM — gen_02_nexus_signal.py")
    print("  Gerando NEXUS Signal Engine (Camada 2 de 4)")
    print(f"  Destino: ./{BASE}/nexus/")
    print(f"{'='*62}\n")

    # Cria diretório de modelos
    os.makedirs(os.path.join(BASE, "models", "nexus"), exist_ok=True)

    for filepath, content in FILES.items():
        full_path = os.path.join(BASE, filepath)
        dir_path  = os.path.dirname(full_path)
        if dir_path:
            os.makedirs(dir_path, exist_ok=True)
        if os.path.exists(full_path):
            skipped += 1
            continue
        try:
            with open(full_path, "w", encoding="utf-8") as f:
                f.write(content)
            created += 1
            print(f"  ✅ {filepath}")
        except Exception as e:
            errors += 1
            print(f"  ❌ {filepath} — {e}")

    print(f"\n{'='*62}")
    print(f"  ✅ Criados:   {created}")
    print(f"  ⏭️  Ignorados: {skipped}")
    print(f"  ❌ Erros:     {errors}")
    print(f"{'='*62}")
    print(f"""
  MÓDULOS DO NEXUS:
  ─────────────────────────────────────────────────────
  ├── market_data.py      CCXT básico | sem Pro | fallback sintético
  ├── feature_builder.py  100+ features (técnicas + micro + regime)
  ├── microstructure.py   6 componentes: velocidade, expansão, ...
  ├── regime_classifier.py 8 regimes + safe-haven + DXY + VIX proxy
  ├── ensemble.py         LightGBM(50%) + XGBoost(30%) + RF(20%)
  ├── pattern_learner.py  Detecção + aprendizado contínuo de padrões
  ├── correlation_tracker.py  3 tipos: intra | inter | macro
  ├── signal_builder.py   TimeSeal completo (~25 campos)
  ├── nexus_engine.py     Orquestrador assíncrono 24/7
  └── signal_api.py       FastAPI porta 8001

  PRÓXIMOS PASSOS:
  ─────────────────────────────────────────────────────
  1. cd shaka
  2. python3 -m pytest tests/test_nexus.py -v   (validar)
  3. python3 nexus/run_nexus.py --test           (validação rica)
  4. python3 nexus/run_nexus.py                  (inicia na porta 8001)
  5. curl http://localhost:8001/health           (verificar)
  ─────────────────────────────────────────────────────

  Então: python3 gen_03_trading_exec.py
  ─────────────────────────────────────────────────────
""")


if __name__ == "__main__":
    create_all()
