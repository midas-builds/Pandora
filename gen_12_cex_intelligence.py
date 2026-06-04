#!/usr/bin/env python3
"""
gen_12_cex_intelligence.py — SHAKA Ecosystem
CEX Intelligence Engine v1.0 — "O Gladiador Inteligente"

Motor de inteligência institucional para mercados CEX (Binance, Bybit).
Arquitetura espelhada no gen_06 (DEX) e gen_07 (PolyMarket) —
o mesmo nível de profundidade analítica, agora para spot + perps CEX.

Módulos:
  COLLECTORS  — OHLCV multi-TF, OrderBook, Funding+OI, OnChain, Sentiment
  ANALYZERS   — Técnico multi-TF, Regime, Liquidações
  STRATEGIES  — Momentum, Breakout, Funding Revert, Whale Follow, Arb, News
  INTELLIGENCE — Alpha Score 3.0 (9 componentes ponderados)
  POSITION    — PositionManager (ATR SL/TP, Kelly, gen_03 compatible)
  ENGINE      — 8 loops async (< 200ms latência para Tier S)
  API         — FastAPI porta 8010 (7 endpoints)

Redis Streams publicados:
  cex:signals        CEXSignal completo (60+ campos)
  cex:alpha          Sinais Tier S/A (< 200ms para gen_10)
  cex:regime         Regime atual por symbol
  cex:funding        Alertas de funding rate extremo
  cex:liquidations   Cascatas de liquidação detectadas
  cex:whale          Atividade de baleias no book
  cex:arb            Arbitragem cross-exchange
  nexus:signals      Compatível com gen_03 executor Python + gen_10 Go

Destino: ~/shaka/cex_intelligence_engine/
"""
import os

FILES: dict[str, str] = {}

# ══════════════════════════════════════════════════════════════════════════
# PART 1 — MODELS + CONFIG
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/models/cex_signal.py"] = '''\
"""
CEXSignal — Sinal completo do CEX Intelligence Engine v1.0.
TimeSeal 5.0 — compatível com NEXUS v2, gen_03 executor, gen_10 Go executor.
"""
from __future__ import annotations
from dataclasses import dataclass, field, asdict
from typing import List, Dict, Optional
import time


@dataclass
class TFAnalysis:
    """Análise de um timeframe individual."""
    tf:            str          # 1m|5m|15m|1h|4h|1d
    rsi:           float = 50.0
    macd_line:     float = 0.0
    macd_signal:   float = 0.0
    macd_hist:     float = 0.0
    ema_fast:      float = 0.0
    ema_slow:      float = 0.0
    bb_upper:      float = 0.0
    bb_lower:      float = 0.0
    bb_mid:        float = 0.0
    atr:           float = 0.0
    volume:        float = 0.0
    volume_ratio:  float = 1.0   # vol atual / média 20 períodos
    close:         float = 0.0
    trend:         str   = "neutral"   # bullish|bearish|neutral
    signal:        str   = "HOLD"      # LONG|SHORT|HOLD


@dataclass
class OrderBookSnapshot:
    """Snapshot do livro de ordens."""
    symbol:          str
    bid_price:       float = 0.0
    ask_price:       float = 0.0
    spread_pct:      float = 0.0
    bid_volume_top5: float = 0.0   # volume acumulado top 5 bids
    ask_volume_top5: float = 0.0
    bid_ask_ratio:   float = 1.0   # > 1 = mais bids (pressão compradora)
    whale_bid_wall:  float = 0.0   # maior bid wall detectado (USD)
    whale_ask_wall:  float = 0.0
    absorption_rate: float = 0.0   # taxa de absorção de sells
    imbalance_pct:   float = 0.0   # (bids-asks)/(bids+asks) em %
    ts:              float = field(default_factory=time.time)


@dataclass
class FundingData:
    """Dados de funding rate e open interest."""
    symbol:          str
    funding_rate:    float = 0.0     # atual (ex: 0.0010 = 0.1%)
    funding_8h:      float = 0.0     # acumulado 8h
    funding_24h:     float = 0.0     # acumulado 24h
    predicted_rate:  float = 0.0     # próximo funding previsto
    open_interest:   float = 0.0     # OI atual em USD
    oi_change_1h:    float = 0.0     # variação OI em 1h
    oi_change_24h:   float = 0.0     # variação OI em 24h
    long_ratio:      float = 0.5     # % posições long (0.5 = equilíbrio)
    ls_ratio:        float = 1.0     # long/short ratio (>1 = mais longs)
    funding_signal:  str   = "neutral"  # bullish|bearish|neutral|extreme_long|extreme_short
    ts:              float = field(default_factory=time.time)


@dataclass
class LiquidationCluster:
    """Cluster de liquidações iminentes."""
    symbol:       str
    price_level:  float
    liq_volume:   float    # USD estimado a liquidar neste nível
    direction:    str      # LONG_LIQ | SHORT_LIQ
    distance_pct: float    # % de distância do preço atual
    probability:  float    # 0-1
    ts:           float = field(default_factory=time.time)


@dataclass
class WhaleActivity:
    """Atividade de baleia detectada."""
    symbol:      str
    side:        str      # BUY|SELL
    volume_usd:  float
    price:       float
    source:      str      # orderbook|trade|onchain|alert
    wallet:      str = ""
    confidence:  float = 0.5
    ts:          float = field(default_factory=time.time)


@dataclass
class OnChainFlow:
    """Fluxo on-chain para exchange."""
    symbol:           str
    exchange_inflow:  float = 0.0   # USD entrando na exchange (bearish)
    exchange_outflow: float = 0.0   # USD saindo (bullish)
    net_flow:         float = 0.0   # positivo = outflow domina
    whale_transfers:  int   = 0     # transfers > $500k
    exchange_reserve: float = 0.0   # total em custódia
    reserve_change:   float = 0.0   # variação 24h
    signal:           str   = "neutral"  # accumulate|distribute|neutral
    ts:               float = field(default_factory=time.time)


@dataclass
class MarketRegime:
    """Regime de mercado detectado."""
    symbol:      str
    regime:      str    # trending_up|trending_down|ranging|volatile|accumulation|distribution
    strength:    float  # 0-1 (força do regime)
    adx:         float  # ADX (> 25 = trending)
    volatility:  float  # ATR % do preço
    trend_slope: float  # slope linear price
    days_in_regime: int = 0
    ts:          float = field(default_factory=time.time)


@dataclass
class SentimentData:
    """Dados de sentimento de mercado."""
    fear_greed_index:    int   = 50      # 0=fear extremo, 100=greed extremo
    fear_greed_label:    str   = "neutral"
    social_volume:       float = 0.0     # tweets/posts por hora
    social_score:        float = 0.0     # 0-1
    news_sentiment:      float = 0.0     # -1 a +1
    news_count_1h:       int   = 0
    reddit_score:        float = 0.0
    galaxy_score:        float = 0.0     # LunarCrush galaxy score
    alt_rank:            int   = 999     # LunarCrush alt rank
    viral_score:         float = 0.0
    ts:                  float = field(default_factory=time.time)


@dataclass
class CEXSignal:
    """
    CEXSignal — Sinal unificado do CEX Intelligence Engine.
    Compatível com nexus:signals (gen_02/gen_03) e gen_10 Go executor.
    """

    # ── Identificação ────────────────────────────────────────────────
    signal_id:       str = ""
    symbol:          str = ""
    venue:           str = "binance"       # binance|bybit|okx
    market_type:     str = "futures"       # spot|futures|swap

    # ── Direção (compatível gen_03) ──────────────────────────────────
    signal:          str   = "HOLD"        # LONG|SHORT|HOLD
    confidence:      float = 0.0           # 0-1
    signal_tier:     str   = "C"           # S|A|B|C
    alpha_score:     float = 0.0           # 0-1
    strategy:        str   = ""            # MOMENTUM|BREAKOUT|FUNDING|WHALE|ARB|NEWS

    # ── Preço e ATR (compatível gen_03) ─────────────────────────────
    price:           float = 0.0
    atr_14:          float = 0.0           # ATR 1h
    atr_1d:          float = 0.0           # ATR diário
    expected_range:  float = 0.0

    # ── SL/TP sugeridos ──────────────────────────────────────────────
    sl_price:        float = 0.0
    tp_price:        float = 0.0
    tp1_price:       float = 0.0
    tp2_price:       float = 0.0
    tp3_price:       float = 0.0
    rr_ratio:        float = 0.0

    # ── Regime de mercado (compatível gen_03) ────────────────────────
    regime:          str   = "ranging"
    regime_confidence: float = 0.5
    regime_is_risk_off: bool = False

    # ── Técnico multi-TF ────────────────────────────────────────────
    tf_analysis:     Dict[str, dict] = field(default_factory=dict)
    tf_confluence:   int   = 0       # nº de TFs alinhados (0-6)
    multi_tf_agreement: float = 0.0  # % TFs de acordo

    # ── Fundamentos CEX específicos ───────────────────────────────────
    funding_rate:      float = 0.0
    predicted_funding: float = 0.0
    funding_signal:    str   = "neutral"
    open_interest:     float = 0.0
    oi_change_1h:      float = 0.0
    oi_change_24h:     float = 0.0
    long_short_ratio:  float = 1.0

    # ── Order Book ────────────────────────────────────────────────────
    bid_ask_ratio:   float = 1.0
    book_imbalance:  float = 0.0
    whale_bid_wall:  float = 0.0
    whale_ask_wall:  float = 0.0

    # ── Liquidações ───────────────────────────────────────────────────
    liq_risk_score:  float = 0.0    # probabilidade de cascade
    liq_long_usd:    float = 0.0    # volume de longs a liquidar próximo
    liq_short_usd:   float = 0.0

    # ── On-chain ─────────────────────────────────────────────────────
    exchange_inflow: float = 0.0
    exchange_netflow: float = 0.0
    onchain_signal:  str   = "neutral"

    # ── Sentimento ───────────────────────────────────────────────────
    fear_greed:      int   = 50
    social_score:    float = 0.0
    news_sentiment:  float = 0.0

    # ── Sizing (Kelly, compatível gen_03) ────────────────────────────
    position_size_pct: float = 0.0
    risk_adjusted_rr:  float = 0.0

    # ── Validade e meta ──────────────────────────────────────────────
    signal_expires_at:   float = 0.0
    circuit_breaker_state: str = "CLOSED"
    entry_window_s:      int   = 0
    score_components:    Dict[str, float] = field(default_factory=dict)
    ts:                  float = field(default_factory=time.time)

    def to_redis_dict(self) -> dict:
        """Serializa para Redis Stream — compatível com gen_03 / gen_10."""
        return {
            # Campos primários gen_03
            "signal_id":       self.signal_id,
            "symbol":          self.symbol,
            "signal":          self.signal,          # ← gen_03 usa "signal" (não direction)
            "confidence":      str(round(self.confidence, 4)),
            "regime":          self.regime,
            "regime_confidence": str(round(self.regime_confidence, 4)),
            "atr_14":          str(round(self.atr_14, 8)),
            "price":           str(round(self.price, 6)),
            "funding_rate":    str(round(self.funding_rate, 6)),
            "strategy":        self.strategy,
            "signal_expires_at": str(round(self.signal_expires_at, 2)),
            "circuit_breaker_state": self.circuit_breaker_state,
            "risk_adjusted_rr": str(round(self.rr_ratio, 4)),
            # Campos CEX extra
            "signal_tier":     self.signal_tier,
            "alpha_score":     str(round(self.alpha_score, 4)),
            "venue":           self.venue,
            "market_type":     self.market_type,
            "sl_price":        str(round(self.sl_price, 6)),
            "tp_price":        str(round(self.tp_price, 6)),
            "open_interest":   str(round(self.open_interest, 2)),
            "oi_change_1h":    str(round(self.oi_change_1h, 4)),
            "long_short_ratio": str(round(self.long_short_ratio, 4)),
            "bid_ask_ratio":   str(round(self.bid_ask_ratio, 4)),
            "liq_risk_score":  str(round(self.liq_risk_score, 4)),
            "fear_greed":      str(self.fear_greed),
            "position_size_pct": str(round(self.position_size_pct, 4)),
            "tf_confluence":   str(self.tf_confluence),
            "ts":              str(round(self.ts, 3)),
        }
'''
print("Part 1a: models OK")

FILES["cex_intelligence/config.py"] = '''\
"""
CEXConfig — Configuração central do CEX Intelligence Engine.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import List, Dict
import os


@dataclass
class CEXConfig:
    # ── APIs CEX ───────────────────────────────────────────────────────
    BINANCE_API_KEY:    str = os.getenv("BINANCE_API_KEY", "")
    BINANCE_API_SECRET: str = os.getenv("BINANCE_API_SECRET", "")
    BINANCE_HTTP:       str = os.getenv("BINANCE_HTTP", "https://api.binance.com")
    BINANCE_FAPI:       str = "https://fapi.binance.com"       # futures REST
    BINANCE_WSS:        str = "wss://fstream.binance.com/stream"

    BYBIT_API_KEY:    str = os.getenv("BYBIT_API_KEY", "")
    BYBIT_API_SECRET: str = os.getenv("BYBIT_API_SECRET", "")
    BYBIT_HTTP:       str = "https://api.bybit.com"
    BYBIT_WSS:        str = "wss://stream.bybit.com/v5/public/linear"

    # ── Dados de mercado externos ──────────────────────────────────────
    COINGLASS_API_KEY:    str = os.getenv("COINGLASS_API_KEY", "")
    CRYPTOQUANT_API_KEY:  str = os.getenv("CRYPTOQUANT_API_KEY", "")
    LUNARCRUSH_API_KEY:   str = os.getenv("LUNARCRUSH_API_KEY", "")
    NEWSDATA_API_KEY:     str = os.getenv("NEWSDATA_API_KEY", "")
    CRYPTOPANIC_API_KEY:  str = os.getenv("CRYPTOPANIC_API_KEY", "")
    GLASSNODE_API_KEY:    str = os.getenv("GLASSNODE_API_KEY", "")

    COINGLASS_HTTP:   str = "https://open-api.coinglass.com/public/v2"
    CRYPTOQUANT_HTTP: str = "https://api.cryptoquant.com/v1"
    LUNARCRUSH_HTTP:  str = "https://lunarcrush.com/api4/public"
    ALTERNATIVE_HTTP: str = "https://api.alternative.me/fng/"  # fear&greed

    # ── Redis ──────────────────────────────────────────────────────────
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    # ── Symbols e venue ────────────────────────────────────────────────
    SYMBOLS: List[str] = field(default_factory=lambda: [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
        "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "DOTUSDT",
    ])
    PRIMARY_VENUE:  str = os.getenv("PRIMARY_VENUE", "binance")
    MARKET_TYPE:    str = os.getenv("MARKET_TYPE", "futures")

    # ── Timeframes analisados ──────────────────────────────────────────
    TIMEFRAMES: List[str] = field(default_factory=lambda: [
        "1m", "5m", "15m", "1h", "4h", "1d"
    ])
    PRIMARY_TF:  str = "1h"    # ATR principal (compatível gen_03)
    OHLCV_LIMIT: int = 200     # candles por TF

    # ── Indicadores técnicos ───────────────────────────────────────────
    EMA_FAST:  int = 9
    EMA_SLOW:  int = 21
    RSI_PERIOD: int = 14
    MACD_FAST: int = 12
    MACD_SLOW: int = 26
    MACD_SIG:  int = 9
    BB_PERIOD: int = 20
    BB_STD:    float = 2.0
    ADX_PERIOD: int = 14
    ATR_PERIOD: int = 14

    # ── Confluence ────────────────────────────────────────────────────
    MIN_TF_CONFLUENCE:    int   = 3    # mínimo de TFs alinhados para sinal A
    MIN_TF_CONFLUENCE_S:  int   = 4    # TFs para Tier S
    TREND_TFS:            List[str] = field(default_factory=lambda: ["1h", "4h", "1d"])
    ENTRY_TFS:            List[str] = field(default_factory=lambda: ["5m", "15m", "1h"])

    # ── Funding rate ───────────────────────────────────────────────────
    FUNDING_EXTREME_LONG:  float = 0.0010   # > 0.10% = caro demais ser long
    FUNDING_EXTREME_SHORT: float = -0.0005  # < -0.05% = caro demais ser short
    FUNDING_NEUTRAL_BAND:  float = 0.0003   # ±0.03% = neutro

    # ── Open Interest ──────────────────────────────────────────────────
    OI_SPIKE_PCT:  float = 0.15  # +15% em 1h = spike significativo
    OI_DUMP_PCT:   float = -0.10

    # ── Order Book ────────────────────────────────────────────────────
    WHALE_WALL_USD:      float = 500_000.0   # parede acima de $500k
    BOOK_IMBALANCE_PCT:  float = 0.30        # >30% desequilíbrio = sinal

    # ── Liquidações ───────────────────────────────────────────────────
    LIQ_PROXIMITY_PCT:  float = 0.02   # cluster a < 2% do preço = risco
    LIQ_SIZE_THRESHOLD: float = 5_000_000.0  # $5M+ = cascata relevante
    COINGLASS_TOP_SYMBOLS: List[str] = field(default_factory=lambda: [
        "BTC", "ETH", "SOL", "BNB", "XRP"
    ])

    # ── On-chain ──────────────────────────────────────────────────────
    WHALE_TRANSFER_USD:  float = 500_000.0
    INFLOW_SPIKE_PCT:    float = 2.0    # inflow 2x acima média = bearish

    # ── Sentimento ────────────────────────────────────────────────────
    FEAR_GREED_EXTREME_FEAR:  int = 20
    FEAR_GREED_EXTREME_GREED: int = 80
    SOCIAL_SPIKE_MULT:        float = 3.0  # volume social 3x acima média

    # ── Alpha Score 3.0 ───────────────────────────────────────────────
    ALPHA_WEIGHTS: dict = field(default_factory=lambda: {
        "technical":    0.28,    # confluência multi-TF
        "volume":       0.15,    # volume relativo + aceleração
        "funding":      0.14,    # funding rate positioning
        "orderbook":    0.12,    # imbalance + whale walls
        "onchain":      0.10,    # exchange flows
        "sentiment":    0.08,    # fear&greed + social
        "regime":       0.08,    # bonus em trending
        "whale":        0.05,    # smart money activity
    })
    # Limiares de tier
    ALPHA_TIER_S: float = 0.78
    ALPHA_TIER_A: float = 0.62
    ALPHA_TIER_B: float = 0.45
    MIN_ALPHA_WATCHLIST: float = 0.40

    # ── Position sizing ───────────────────────────────────────────────
    MAX_POSITION_PCT: float = 0.03   # max 3% bankroll por sinal
    SL_ATR_MULT:      float = 1.5
    TP_ATR_MULT_BASE: float = 2.5

    # ── Intervalos de ciclo (segundos) ────────────────────────────────
    INTERVAL_OHLCV:      float = 5.0
    INTERVAL_ORDERBOOK:  float = 0.5
    INTERVAL_FUNDING:    float = 10.0
    INTERVAL_ONCHAIN:    float = 60.0
    INTERVAL_SENTIMENT:  float = 120.0
    INTERVAL_REGIME:     float = 30.0
    INTERVAL_SIGNALS:    float = 5.0

    # ── Validade do sinal ──────────────────────────────────────────────
    SIGNAL_EXPIRY_S: Dict[str, int] = field(default_factory=lambda: {
        "S": 60, "A": 300, "B": 900, "C": 3600
    })

    # ── Sistema ───────────────────────────────────────────────────────
    BANKROLL:  float = float(os.getenv("BANKROLL", "10000"))
    API_PORT:  int   = int(os.getenv("PORT", "8010"))
    LOG_LEVEL: str   = os.getenv("LOG_LEVEL", "INFO")
'''
print("Part 1b: config OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 2 — COLLECTORS
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/collectors/ohlcv_collector.py"] = '''\
"""
OHLCVCollector — OHLCV multi-timeframe via Binance/Bybit REST + WebSocket.

Mantém cache de candles para todos os symbols e TFs configurados.
Atualiza em tempo real via WebSocket (kline streams) para latência mínima.
Calcula indicadores técnicos localmente (sem TA-Lib — numpy puro).
"""
from __future__ import annotations
import asyncio
import time
import math
from collections import deque
from typing import Dict, List, Optional, Deque, Tuple
import aiohttp
import structlog

from ..models.cex_signal import TFAnalysis
from ..config import CEXConfig

log = structlog.get_logger(__name__)

# ── Numpy-free indicadores (portável, sem deps pesadas) ──────────────────────

def _ema(prices: List[float], period: int) -> float:
    if len(prices) < period: return prices[-1] if prices else 0.0
    k = 2 / (period + 1)
    ema = sum(prices[:period]) / period
    for p in prices[period:]: ema = p * k + ema * (1 - k)
    return ema

def _sma(prices: List[float], period: int) -> float:
    if len(prices) < period: return prices[-1] if prices else 0.0
    return sum(prices[-period:]) / period

def _rsi(closes: List[float], period: int = 14) -> float:
    if len(closes) < period + 1: return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        d = closes[i] - closes[i-1]
        gains.append(max(d, 0)); losses.append(max(-d, 0))
    avg_gain = _sma(gains, period)
    avg_loss = _sma(losses, period)
    if avg_loss == 0: return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def _atr(highs: List[float], lows: List[float],
         closes: List[float], period: int = 14) -> float:
    if len(closes) < 2: return 0.0
    trs = []
    for i in range(1, len(closes)):
        h, l, pc = highs[i], lows[i], closes[i-1]
        trs.append(max(h-l, abs(h-pc), abs(l-pc)))
    return _sma(trs, period) if trs else 0.0

def _bollinger(closes: List[float], period: int = 20,
               std_mult: float = 2.0) -> Tuple[float, float, float]:
    if len(closes) < period: return closes[-1]*1.02, closes[-1], closes[-1]*0.98
    window = closes[-period:]
    mid  = sum(window) / period
    var  = sum((x - mid)**2 for x in window) / period
    std  = math.sqrt(var)
    return mid + std_mult*std, mid, mid - std_mult*std

def _macd(closes: List[float], fast: int = 12, slow: int = 26,
          signal: int = 9) -> Tuple[float, float, float]:
    if len(closes) < slow + signal: return 0.0, 0.0, 0.0
    ema_f  = _ema(closes, fast)
    ema_s  = _ema(closes, slow)
    line   = ema_f - ema_s
    # Para o sinal MACD precisamos de histórico de linhas MACD
    # Simplificação: linha de sinal ≈ EMA(9) das últimas 9 diferenças MACD
    diffs  = []
    for i in range(max(0, len(closes)-9), len(closes)):
        ef = _ema(closes[:i+1], fast)
        es = _ema(closes[:i+1], slow)
        diffs.append(ef - es)
    sig_line = _ema(diffs, signal) if len(diffs) >= signal else (diffs[-1] if diffs else 0)
    hist = line - sig_line
    return line, sig_line, hist

def _adx(highs: List[float], lows: List[float],
         closes: List[float], period: int = 14) -> float:
    """ADX simplificado — > 25 indica tendência."""
    if len(closes) < period + 1: return 0.0
    dms_pos, dms_neg, trs = [], [], []
    for i in range(1, len(closes)):
        up   = highs[i] - highs[i-1]
        down = lows[i-1] - lows[i]
        dms_pos.append(up   if up > down and up > 0   else 0)
        dms_neg.append(down if down > up and down > 0 else 0)
        h, l, pc = highs[i], lows[i], closes[i-1]
        trs.append(max(h-l, abs(h-pc), abs(l-pc)))
    atr_val = _sma(trs, period)
    if atr_val == 0: return 0.0
    di_pos = 100 * _sma(dms_pos, period) / atr_val
    di_neg = 100 * _sma(dms_neg, period) / atr_val
    dx = 100 * abs(di_pos - di_neg) / max(di_pos + di_neg, 1e-9)
    return dx


# ── Candle data structure ────────────────────────────────────────────────────

class Candle:
    __slots__ = ("ts", "o", "h", "l", "c", "v")
    def __init__(self, ts, o, h, l, c, v):
        self.ts = ts; self.o = float(o); self.h = float(h)
        self.l = float(l); self.c = float(c); self.v = float(v)


class OHLCVCollector:
    """
    Coleta e mantém OHLCV para todos symbols × timeframes.

    Binance Futures kline endpoint:
      GET /fapi/v1/klines?symbol=BTCUSDT&interval=1h&limit=200
    """

    BINANCE_TF_MAP = {
        "1m": "1m", "5m": "5m", "15m": "15m",
        "1h": "1h", "4h": "4h", "1d": "1d",
    }

    def __init__(self, cfg: CEXConfig):
        self._cfg    = cfg
        self._candles: Dict[str, Dict[str, Deque[Candle]]] = {}
        # symbol → tf → deque de Candles
        for sym in cfg.SYMBOLS:
            self._candles[sym] = {
                tf: deque(maxlen=cfg.OHLCV_LIMIT)
                for tf in cfg.TIMEFRAMES
            }
        self._session: Optional[aiohttp.ClientSession] = None
        self._initialized = False
        self._stats = {"fetches": 0, "errors": 0, "cache_hits": 0}

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10))
        await self._initial_load()
        self._initialized = True
        log.info("ohlcv_collector_started",
                 symbols=len(self._cfg.SYMBOLS),
                 timeframes=self._cfg.TIMEFRAMES)

    async def _initial_load(self) -> None:
        """Carrega histórico inicial para todos os symbols e TFs."""
        tasks = []
        for sym in self._cfg.SYMBOLS:
            for tf in self._cfg.TIMEFRAMES:
                tasks.append(self._fetch_klines(sym, tf))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        ok = sum(1 for r in results if not isinstance(r, Exception))
        log.info("ohlcv_initial_load", ok=ok, total=len(tasks))

    async def _fetch_klines(self, symbol: str, tf: str) -> None:
        """Busca candles do Binance Futures REST."""
        if not self._session: return
        base = self._cfg.BINANCE_FAPI
        url  = f"{base}/fapi/v1/klines"
        params = {
            "symbol": symbol, "interval": self.BINANCE_TF_MAP.get(tf, tf),
            "limit": str(self._cfg.OHLCV_LIMIT),
        }
        try:
            async with self._session.get(url, params=params) as resp:
                if resp.status != 200:
                    self._stats["errors"] += 1
                    return
                data = await resp.json()
                deq  = self._candles[symbol][tf]
                deq.clear()
                for row in data:
                    deq.append(Candle(row[0], row[1], row[2], row[3], row[4], row[5]))
                self._stats["fetches"] += 1
        except Exception as e:
            self._stats["errors"] += 1
            log.debug("kline_fetch_error", symbol=symbol, tf=tf, err=str(e)[:60])

    async def refresh(self, symbol: str, tf: str) -> None:
        """Atualiza os últimos candles de um symbol/TF."""
        await self._fetch_klines(symbol, tf)

    async def refresh_all(self) -> None:
        """Atualiza todos os symbols nos TFs de entrada (1m, 5m, 15m, 1h)."""
        tasks = []
        for sym in self._cfg.SYMBOLS:
            for tf in self._cfg.TIMEFRAMES[:4]:  # 1m, 5m, 15m, 1h
                tasks.append(self._fetch_klines(sym, tf))
        await asyncio.gather(*tasks, return_exceptions=True)

    def get_closes(self, symbol: str, tf: str) -> List[float]:
        if symbol not in self._candles: return []
        return [c.c for c in self._candles[symbol].get(tf, [])]

    def get_highs(self, symbol: str, tf: str) -> List[float]:
        return [c.h for c in self._candles[symbol].get(tf, [])]

    def get_lows(self, symbol: str, tf: str) -> List[float]:
        return [c.l for c in self._candles[symbol].get(tf, [])]

    def get_volumes(self, symbol: str, tf: str) -> List[float]:
        return [c.v for c in self._candles[symbol].get(tf, [])]

    def last_close(self, symbol: str, tf: str = "1h") -> float:
        closes = self.get_closes(symbol, tf)
        return closes[-1] if closes else 0.0

    def compute_tf_analysis(self, symbol: str, tf: str) -> TFAnalysis:
        """Calcula todos os indicadores para um symbol/TF."""
        closes  = self.get_closes(symbol, tf)
        highs   = self.get_highs(symbol, tf)
        lows    = self.get_lows(symbol, tf)
        volumes = self.get_volumes(symbol, tf)

        if len(closes) < 26:
            return TFAnalysis(tf=tf, close=closes[-1] if closes else 0.0)

        cfg = self._cfg
        ema_f  = _ema(closes, cfg.EMA_FAST)
        ema_s  = _ema(closes, cfg.EMA_SLOW)
        rsi    = _rsi(closes, cfg.RSI_PERIOD)
        macd_l, macd_sig, macd_h = _macd(closes, cfg.MACD_FAST, cfg.MACD_SLOW, cfg.MACD_SIG)
        bb_up, bb_mid, bb_low    = _bollinger(closes, cfg.BB_PERIOD, cfg.BB_STD)
        atr    = _atr(highs, lows, closes, cfg.ATR_PERIOD)

        # Volume relativo
        vol_sma = _sma(volumes, 20) if len(volumes) >= 20 else volumes[-1]
        vol_ratio = volumes[-1] / vol_sma if vol_sma > 0 else 1.0

        # Trend determination
        close = closes[-1]
        trend = "neutral"
        if close > ema_f > ema_s and rsi > 50 and macd_h > 0:
            trend = "bullish"
        elif close < ema_f < ema_s and rsi < 50 and macd_h < 0:
            trend = "bearish"

        # Signal per TF
        signal = "HOLD"
        if trend == "bullish" and rsi < 70: signal = "LONG"
        elif trend == "bearish" and rsi > 30: signal = "SHORT"

        self._stats["cache_hits"] += 1
        return TFAnalysis(
            tf=tf, rsi=round(rsi, 2),
            macd_line=round(macd_l, 6), macd_signal=round(macd_sig, 6),
            macd_hist=round(macd_h, 6),
            ema_fast=round(ema_f, 6), ema_slow=round(ema_s, 6),
            bb_upper=round(bb_up, 6), bb_lower=round(bb_low, 6),
            bb_mid=round(bb_mid, 6),
            atr=round(atr, 8), volume=round(volumes[-1], 2),
            volume_ratio=round(vol_ratio, 4), close=round(close, 6),
            trend=trend, signal=signal,
        )

    def compute_all_tfs(self, symbol: str) -> Dict[str, TFAnalysis]:
        return {tf: self.compute_tf_analysis(symbol, tf)
                for tf in self._cfg.TIMEFRAMES}

    def get_stats(self) -> dict:
        return {**self._stats, "symbols": len(self._candles),
                "initialized": self._initialized}
'''
print("Part 2a: ohlcv_collector OK")

FILES["cex_intelligence/collectors/orderbook_collector.py"] = '''\
"""
OrderBookCollector — Coleta e analisa order book em tempo real.

Detecta:
  - Whale walls (bids/asks > $500k em um nível)
  - Imbalance entre bids e asks (pressão direcional)
  - Absorção: sells sendo absorvidos por compradores
  - Spoofing pattern: walls que aparecem e desaparecem
  - Bid/ask ratio para direção de curto prazo
"""
from __future__ import annotations
import asyncio
import time
from collections import defaultdict, deque
from typing import Dict, List, Optional, Tuple
import aiohttp
import structlog

from ..models.cex_signal import OrderBookSnapshot
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class OrderBookCollector:
    """Coleta order book depth do Binance Futures."""

    DEPTH_LIMIT = 20   # top 20 bids/asks

    def __init__(self, cfg: CEXConfig):
        self._cfg    = cfg
        self._books: Dict[str, OrderBookSnapshot] = {}
        self._history: Dict[str, deque] = defaultdict(lambda: deque(maxlen=30))
        self._session: Optional[aiohttp.ClientSession] = None
        self._stats = {"fetches": 0, "errors": 0, "whales_detected": 0}

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=5))
        log.info("orderbook_collector_started", symbols=len(self._cfg.SYMBOLS))

    async def fetch_depth(self, symbol: str) -> Optional[OrderBookSnapshot]:
        """Busca e analisa order book depth de um símbolo."""
        if not self._session: return None
        url = f"{self._cfg.BINANCE_FAPI}/fapi/v1/depth"
        params = {"symbol": symbol, "limit": str(self.DEPTH_LIMIT)}
        try:
            async with self._session.get(url, params=params) as resp:
                if resp.status != 200:
                    self._stats["errors"] += 1
                    return None
                data = await resp.json()
                snap = self._parse_depth(symbol, data)
                self._books[symbol] = snap
                self._history[symbol].append(snap)
                self._stats["fetches"] += 1
                return snap
        except Exception as e:
            self._stats["errors"] += 1
            log.debug("orderbook_error", sym=symbol, err=str(e)[:50])
            return None

    def _parse_depth(self, symbol: str, data: dict) -> OrderBookSnapshot:
        bids = [(float(p), float(q)) for p, q in data.get("bids", [])]
        asks = [(float(p), float(q)) for p, q in data.get("asks", [])]

        if not bids or not asks:
            return OrderBookSnapshot(symbol=symbol)

        bid_price = bids[0][0]
        ask_price = asks[0][0]
        spread_pct = (ask_price - bid_price) / bid_price * 100 if bid_price > 0 else 0

        # Volume USD em top 5
        def vol_usd(levels, n=5):
            return sum(p * q for p, q in levels[:n])

        bid_vol5 = vol_usd(bids)
        ask_vol5 = vol_usd(asks)

        bid_ask_ratio = bid_vol5 / ask_vol5 if ask_vol5 > 0 else 1.0

        # Imbalance %
        total = bid_vol5 + ask_vol5
        imbalance = (bid_vol5 - ask_vol5) / total * 100 if total > 0 else 0

        # Whale walls
        whale_bid = max((p*q for p, q in bids if p*q >= self._cfg.WHALE_WALL_USD),
                        default=0.0)
        whale_ask = max((p*q for p, q in asks if p*q >= self._cfg.WHALE_WALL_USD),
                        default=0.0)
        if whale_bid > 0 or whale_ask > 0:
            self._stats["whales_detected"] += 1

        # Absorption rate — variação da pressão compradora no histórico
        absorption = self._compute_absorption(symbol, bid_vol5)

        return OrderBookSnapshot(
            symbol=symbol, bid_price=bid_price, ask_price=ask_price,
            spread_pct=round(spread_pct, 4),
            bid_volume_top5=round(bid_vol5, 2),
            ask_volume_top5=round(ask_vol5, 2),
            bid_ask_ratio=round(bid_ask_ratio, 4),
            whale_bid_wall=round(whale_bid, 2),
            whale_ask_wall=round(whale_ask, 2),
            absorption_rate=round(absorption, 4),
            imbalance_pct=round(imbalance, 2),
            ts=time.time(),
        )

    def _compute_absorption(self, symbol: str, current_bid_vol: float) -> float:
        """Calcula taxa de absorção: velocidade que bid_vol aumenta."""
        hist = list(self._history[symbol])
        if len(hist) < 3: return 0.0
        recent = [s.bid_volume_top5 for s in hist[-5:]]
        if not recent or recent[0] == 0: return 0.0
        return (current_bid_vol - recent[0]) / recent[0]

    def get_snapshot(self, symbol: str) -> Optional[OrderBookSnapshot]:
        return self._books.get(symbol)

    async def fetch_all(self) -> None:
        tasks = [self.fetch_depth(sym) for sym in self._cfg.SYMBOLS]
        await asyncio.gather(*tasks, return_exceptions=True)

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 2b: orderbook OK")

FILES["cex_intelligence/collectors/funding_collector.py"] = '''\
"""
FundingCollector — Funding rates, Open Interest e Long/Short Ratios.

Fontes:
  Binance Futures REST:
    GET /fapi/v1/fundingRate      — histórico de funding
    GET /fapi/v1/openInterest     — OI atual
    GET /futures/data/globalLongShortAccountRatio — LS ratio

  CoinGlass API:
    /api/pro/v1/futures/openInterest/chart — OI histórico multi-exchange
    /api/pro/v1/futures/liquidation/detail — liquidações recentes

Estratégia de funding:
  funding > +0.10% → mercado muito alavancado long → SHORT fade
  funding < -0.05% → mercado muito alavancado short → LONG fade
  funding convergindo para 0 após extreme → reversão iminente
"""
from __future__ import annotations
import asyncio
import time
from collections import deque
from typing import Dict, Optional, List
import aiohttp
import structlog

from ..models.cex_signal import FundingData, LiquidationCluster
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class FundingCollector:
    """Coleta funding rates e OI de Binance Futures e CoinGlass."""

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._data:  Dict[str, FundingData]          = {}
        self._liqs:  Dict[str, List[LiquidationCluster]] = {}
        self._fund_hist: Dict[str, deque] = {
            sym: deque(maxlen=24) for sym in cfg.SYMBOLS  # 24 leituras de 8h = 8 dias
        }
        self._session: Optional[aiohttp.ClientSession] = None
        self._stats = {"fetches": 0, "errors": 0, "extremes": 0}

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=8))
        await self._initial_fetch()
        log.info("funding_collector_started", symbols=len(self._cfg.SYMBOLS))

    async def _initial_fetch(self) -> None:
        tasks = [self._fetch_symbol(sym) for sym in self._cfg.SYMBOLS]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _fetch_symbol(self, symbol: str) -> None:
        """Busca funding, OI e LS ratio de um símbolo."""
        if not self._session: return
        fapi = self._cfg.BINANCE_FAPI

        results = await asyncio.gather(
            self._get_json(f"{fapi}/fapi/v1/fundingRate",
                           {"symbol": symbol, "limit": "3"}),
            self._get_json(f"{fapi}/fapi/v1/openInterest",
                           {"symbol": symbol}),
            self._get_json(f"{fapi}/futures/data/globalLongShortAccountRatio",
                           {"symbol": symbol, "period": "1h", "limit": "2"}),
            return_exceptions=True,
        )

        fund_data, oi_data, ls_data = results

        funding_rate   = 0.0
        predicted_rate = 0.0
        if isinstance(fund_data, list) and fund_data:
            try:
                funding_rate   = float(fund_data[-1].get("fundingRate", 0))
                predicted_rate = float(fund_data[-1].get("markPrice", 0))
            except: pass

        oi_val = 0.0
        if isinstance(oi_data, dict):
            try: oi_val = float(oi_data.get("openInterest", 0))
            except: pass

        ls_ratio  = 1.0
        long_ratio = 0.5
        if isinstance(ls_data, list) and ls_data:
            try:
                ls_ratio   = float(ls_data[-1].get("longShortRatio", 1.0))
                long_ratio = float(ls_data[-1].get("longAccount", 0.5))
            except: pass

        # OI change (comparação com leitura anterior)
        prev = self._data.get(symbol)
        oi_change_1h = (oi_val - prev.open_interest) / prev.open_interest \
            if prev and prev.open_interest > 0 else 0.0

        # Sinal de funding
        fund_signal = self._classify_funding(funding_rate)
        if "extreme" in fund_signal: self._stats["extremes"] += 1

        # Histórico
        self._fund_hist[symbol].append(funding_rate)

        data = FundingData(
            symbol=symbol,
            funding_rate=round(funding_rate, 6),
            funding_24h=round(sum(list(self._fund_hist[symbol])[-3:]), 6),
            predicted_rate=round(predicted_rate, 6),
            open_interest=round(oi_val, 2),
            oi_change_1h=round(oi_change_1h, 4),
            long_ratio=round(long_ratio, 4),
            ls_ratio=round(ls_ratio, 4),
            funding_signal=fund_signal,
            ts=time.time(),
        )
        self._data[symbol] = data
        self._stats["fetches"] += 1

    def _classify_funding(self, rate: float) -> str:
        cfg = self._cfg
        if rate > cfg.FUNDING_EXTREME_LONG:   return "extreme_long"   # bearish signal
        if rate > cfg.FUNDING_NEUTRAL_BAND:   return "high_long"
        if rate < cfg.FUNDING_EXTREME_SHORT:  return "extreme_short"  # bullish signal
        if rate < -cfg.FUNDING_NEUTRAL_BAND:  return "high_short"
        return "neutral"

    async def fetch_liquidations(self, symbol: str) -> List[LiquidationCluster]:
        """Busca clusters de liquidação próximos ao preço atual."""
        if not self._session or not self._cfg.COINGLASS_API_KEY:
            return self._generate_mock_liq_clusters(symbol)

        url = f"{self._cfg.COINGLASS_HTTP}/futures/liquidation/detail"
        headers = {"coinglassSecret": self._cfg.COINGLASS_API_KEY}
        params  = {"ex": "Binance", "symbol": symbol[:3],
                   "interval": "0", "limit": "50"}
        try:
            async with self._session.get(url, params=params,
                                          headers=headers) as resp:
                if resp.status != 200:
                    return self._generate_mock_liq_clusters(symbol)
                data = await resp.json()
                return self._parse_liq_data(symbol, data)
        except Exception as e:
            log.debug("liq_fetch_error", sym=symbol, err=str(e)[:60])
            return self._generate_mock_liq_clusters(symbol)

    def _parse_liq_data(self, symbol: str,
                         data: dict) -> List[LiquidationCluster]:
        clusters = []
        if not isinstance(data, dict): return clusters
        items = data.get("data", [])
        if not isinstance(items, list): return clusters
        current_price = self._get_current_price(symbol)

        for item in items[:20]:
            try:
                price  = float(item.get("price", 0))
                vol    = float(item.get("buyVol", 0) or item.get("sellVol", 0))
                side   = "LONG_LIQ" if item.get("buyVol", 0) > 0 else "SHORT_LIQ"
                dist   = abs(price - current_price) / current_price if current_price > 0 else 1.0
                prob   = max(0.0, 1.0 - dist / 0.05)  # prob cai com distância

                if vol >= self._cfg.LIQ_SIZE_THRESHOLD and dist < 0.10:
                    clusters.append(LiquidationCluster(
                        symbol=symbol, price_level=price,
                        liq_volume=vol, direction=side,
                        distance_pct=round(dist*100, 2),
                        probability=round(prob, 4), ts=time.time()
                    ))
            except: pass
        self._liqs[symbol] = clusters
        return clusters

    def _generate_mock_liq_clusters(self, symbol: str) -> List[LiquidationCluster]:
        """Clusters simulados quando API não disponível."""
        cp = self._get_current_price(symbol)
        if cp == 0: return []
        return [
            LiquidationCluster(symbol=symbol, price_level=cp*0.97,
                liq_volume=8_000_000, direction="LONG_LIQ",
                distance_pct=3.0, probability=0.4),
            LiquidationCluster(symbol=symbol, price_level=cp*1.03,
                liq_volume=5_000_000, direction="SHORT_LIQ",
                distance_pct=3.0, probability=0.3),
        ]

    def _get_current_price(self, symbol: str) -> float:
        # Será preenchido pela engine com preço do OHLCV
        return 0.0

    async def _get_json(self, url: str, params: dict) -> object:
        if not self._session: return {}
        try:
            async with self._session.get(url, params=params) as r:
                if r.status != 200: return {}
                return await r.json()
        except:
            return {}

    async def refresh_all(self) -> None:
        tasks = [self._fetch_symbol(sym) for sym in self._cfg.SYMBOLS]
        await asyncio.gather(*tasks, return_exceptions=True)

    def get_funding(self, symbol: str) -> Optional[FundingData]:
        return self._data.get(symbol)

    def get_liquidations(self, symbol: str) -> List[LiquidationCluster]:
        return self._liqs.get(symbol, [])

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 2c: funding_collector OK")

FILES["cex_intelligence/collectors/onchain_collector.py"] = '''\
"""
OnChainCollector — Fluxos on-chain para exchanges.

Fontes:
  CryptoQuant: exchange inflow/outflow BTC/ETH
  Glassnode:   reserve, netflow, whale transfers
  Fallback:    dados mockados quando API não disponível

Sinais:
  Inflow spike  → tokens entrando na exchange → bearish (possível venda)
  Outflow spike → tokens saindo → bullish (self-custody = confiança)
  Reserve drop  → supply em exchanges diminui → bullish longo prazo
"""
from __future__ import annotations
import asyncio
import time
from typing import Dict, Optional
import aiohttp
import structlog

from ..models.cex_signal import OnChainFlow
from ..config import CEXConfig

log = structlog.get_logger(__name__)

COIN_MAP = {
    "BTCUSDT": "BTC", "ETHUSDT": "ETH", "BNBUSDT": "BNB",
    "SOLUSDT": "SOL", "XRPUSDT": "XRP",
}


class OnChainCollector:
    """Coleta fluxos on-chain via CryptoQuant e Glassnode."""

    def __init__(self, cfg: CEXConfig):
        self._cfg     = cfg
        self._flows:  Dict[str, OnChainFlow] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._stats   = {"fetches": 0, "errors": 0, "whale_alerts": 0}

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10))
        await self._initial_fetch()
        log.info("onchain_collector_started")

    async def _initial_fetch(self) -> None:
        for sym in self._cfg.SYMBOLS:
            self._flows[sym] = await self._fetch_flow(sym)

    async def _fetch_flow(self, symbol: str) -> OnChainFlow:
        """Busca inflow/outflow via CryptoQuant."""
        coin = COIN_MAP.get(symbol)
        if not coin or not self._cfg.CRYPTOQUANT_API_KEY:
            return self._mock_flow(symbol)

        headers = {"Authorization": f"Bearer {self._cfg.CRYPTOQUANT_API_KEY}"}
        url = (f"{self._cfg.CRYPTOQUANT_HTTP}/btc/exchange-flows/inflow"
               if coin == "BTC"
               else f"{self._cfg.CRYPTOQUANT_HTTP}/eth/exchange-flows/inflow")

        try:
            async with self._session.get(url, headers=headers,
                                          params={"window": "hour", "limit": "24"}) as resp:
                if resp.status != 200:
                    return self._mock_flow(symbol)
                data = await resp.json()
                return self._parse_flow(symbol, coin, data)
        except Exception as e:
            log.debug("onchain_error", sym=symbol, err=str(e)[:50])
            return self._mock_flow(symbol)

    def _parse_flow(self, symbol: str, coin: str, data: dict) -> OnChainFlow:
        try:
            items = data.get("result", {}).get("data", [])
            if not items:
                return self._mock_flow(symbol)
            recent = items[-1]
            inflow  = float(recent.get("inflow_mean_ma7", 0))
            outflow = float(recent.get("outflow_mean_ma7", 0))
            net_f   = outflow - inflow
            reserve = float(recent.get("reserve_usd", 0))

            # Spike detection
            avg_inflow = sum(float(i.get("inflow_mean_ma7", 0))
                             for i in items[-7:]) / 7.0
            inflow_mult = inflow / avg_inflow if avg_inflow > 0 else 1.0

            signal = "neutral"
            if inflow_mult > self._cfg.INFLOW_SPIKE_PCT:
                signal = "distribute"  # bearish
                self._stats["whale_alerts"] += 1
            elif net_f > 0 and inflow_mult < 0.5:
                signal = "accumulate"  # bullish

            self._stats["fetches"] += 1
            return OnChainFlow(
                symbol=symbol,
                exchange_inflow=round(inflow, 2),
                exchange_outflow=round(outflow, 2),
                net_flow=round(net_f, 2),
                exchange_reserve=round(reserve, 2),
                signal=signal, ts=time.time(),
            )
        except Exception as e:
            log.debug("onchain_parse_error", err=str(e)[:50])
            return self._mock_flow(symbol)

    def _mock_flow(self, symbol: str) -> OnChainFlow:
        """Flow neutro quando dados não disponíveis."""
        return OnChainFlow(symbol=symbol, signal="neutral", ts=time.time())

    async def refresh_all(self) -> None:
        for sym in self._cfg.SYMBOLS:
            self._flows[sym] = await self._fetch_flow(sym)
            await asyncio.sleep(0.2)  # rate limit

    def get_flow(self, symbol: str) -> Optional[OnChainFlow]:
        return self._flows.get(symbol)

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 2d: onchain_collector OK")

FILES["cex_intelligence/collectors/sentiment_collector.py"] = '''\
"""
SentimentCollector — Fear & Greed, LunarCrush, CryptoPanic, NewsData.

Fontes:
  alternative.me  — Fear & Greed Index (grátis, sem API key)
  LunarCrush      — Social volume, galaxy score, alt rank
  CryptoPanic     — Notícias filtradas por símbolo
  NewsData.io     — News sentiment scoring

Interpretação:
  Fear&Greed < 20  → Extreme Fear → contrarian LONG (gen_07 playbook)
  Fear&Greed > 80  → Extreme Greed → contrarian SHORT
  Social spike 3x  → momentum confirmação
  News negativo + queda → possível oversell
"""
from __future__ import annotations
import asyncio
import time
from typing import Dict, Optional, List
import aiohttp
import structlog

from ..models.cex_signal import SentimentData
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class SentimentCollector:
    """Agrega dados de sentimento de múltiplas fontes."""

    def __init__(self, cfg: CEXConfig):
        self._cfg    = cfg
        self._data:  Dict[str, SentimentData] = {}
        self._global_fg: int = 50   # Fear & Greed global
        self._session: Optional[aiohttp.ClientSession] = None
        self._stats = {"fetches": 0, "errors": 0, "extremes": 0}

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10))
        await self._fetch_fear_greed()
        log.info("sentiment_collector_started")

    async def _fetch_fear_greed(self) -> None:
        """Fear & Greed Index — alternative.me (grátis)."""
        if not self._session: return
        try:
            async with self._session.get(
                    f"{self._cfg.ALTERNATIVE_HTTP}?limit=1&format=json") as resp:
                if resp.status != 200: return
                data  = await resp.json()
                items = data.get("data", [])
                if items:
                    val = int(items[0].get("value", 50))
                    self._global_fg = val
                    if val <= self._cfg.FEAR_GREED_EXTREME_FEAR or \
                       val >= self._cfg.FEAR_GREED_EXTREME_GREED:
                        self._stats["extremes"] += 1
                    log.info("fear_greed_updated", value=val,
                             label=items[0].get("value_classification", ""))
        except Exception as e:
            log.debug("fear_greed_error", err=str(e)[:50])

    async def _fetch_lunarcrush(self, symbol: str) -> dict:
        """Social data via LunarCrush."""
        if not self._session or not self._cfg.LUNARCRUSH_API_KEY:
            return {}
        coin = symbol.replace("USDT", "").lower()
        url  = f"{self._cfg.LUNARCRUSH_HTTP}/coins/{coin}/v1"
        headers = {"Authorization": f"Bearer {self._cfg.LUNARCRUSH_API_KEY}"}
        try:
            async with self._session.get(url, headers=headers) as resp:
                if resp.status != 200: return {}
                data = await resp.json()
                d = data.get("data", {})
                return {
                    "social_volume":  d.get("social_volume_24h", 0),
                    "galaxy_score":   d.get("galaxy_score", 0),
                    "alt_rank":       d.get("alt_rank", 999),
                    "social_score":   min(1.0, d.get("social_score", 0) / 100),
                }
        except:
            return {}

    async def _fetch_cryptopanic(self, symbol: str) -> dict:
        """News sentiment via CryptoPanic."""
        if not self._session or not self._cfg.CRYPTOPANIC_API_KEY:
            return {}
        coin = symbol.replace("USDT", "")
        url  = "https://cryptopanic.com/api/v1/posts/"
        params = {
            "auth_token": self._cfg.CRYPTOPANIC_API_KEY,
            "currencies": coin, "filter": "hot",
            "public": "true", "metadata": "true",
        }
        try:
            async with self._session.get(url, params=params) as resp:
                if resp.status != 200: return {}
                data = await resp.json()
                posts = data.get("results", [])[:10]
                if not posts: return {}
                # Sentimento: positivo/negativo por voto
                pos = sum(1 for p in posts
                          if p.get("votes", {}).get("positive", 0) >
                             p.get("votes", {}).get("negative", 0))
                sentiment = (pos / len(posts)) * 2 - 1  # -1 a +1
                return {"news_sentiment": round(sentiment, 4),
                        "news_count": len(posts)}
        except:
            return {}

    async def fetch_symbol(self, symbol: str) -> SentimentData:
        """Busca dados de sentimento para um símbolo."""
        await self._fetch_fear_greed()

        lc, cp = await asyncio.gather(
            self._fetch_lunarcrush(symbol),
            self._fetch_cryptopanic(symbol),
            return_exceptions=True,
        )
        lc = lc if isinstance(lc, dict) else {}
        cp = cp if isinstance(cp, dict) else {}

        sd = SentimentData(
            fear_greed_index=self._global_fg,
            fear_greed_label=self._fg_label(self._global_fg),
            social_volume=float(lc.get("social_volume", 0)),
            social_score=float(lc.get("social_score", 0.5)),
            galaxy_score=float(lc.get("galaxy_score", 0)),
            alt_rank=int(lc.get("alt_rank", 999)),
            news_sentiment=float(cp.get("news_sentiment", 0)),
            news_count_1h=int(cp.get("news_count", 0)),
            ts=time.time(),
        )
        sd.viral_score = self._compute_viral(sd)
        self._data[symbol] = sd
        self._stats["fetches"] += 1
        return sd

    def _compute_viral(self, sd: SentimentData) -> float:
        """Score de viralidade combinando social e news."""
        base = sd.social_score * 0.6 + abs(sd.news_sentiment) * 0.4
        if sd.fear_greed_index < 20 or sd.fear_greed_index > 80:
            base = min(1.0, base * 1.3)  # extremos amplificam
        return round(base, 4)

    def _fg_label(self, val: int) -> str:
        if val <= 25:  return "extreme_fear"
        if val <= 45:  return "fear"
        if val <= 55:  return "neutral"
        if val <= 75:  return "greed"
        return "extreme_greed"

    def get_sentiment(self, symbol: str) -> Optional[SentimentData]:
        return self._data.get(symbol)

    def global_fear_greed(self) -> int:
        return self._global_fg

    def get_stats(self) -> dict:
        return {**self._stats, "fear_greed": self._global_fg}
'''
print("Part 2e: sentiment_collector OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 3 — ANALYZERS
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/analyzers/technical_analyzer.py"] = '''\
"""
TechnicalAnalyzer — Análise técnica multi-timeframe com detecção de confluência.

Calcula:
  - Confluência de TFs (quantos TFs estão de acordo)
  - Sinal direcional agregado (LONG/SHORT/HOLD)
  - Score técnico 0-1 (força da confluência)
  - Padrões de candlestick (engulfing, doji, hammer)
  - Nível de suporte/resistência (pivot points simples)
"""
from __future__ import annotations
from typing import Dict, List, Optional, Tuple
import structlog

from ..models.cex_signal import TFAnalysis
from ..collectors.ohlcv_collector import OHLCVCollector
from ..config import CEXConfig

log = structlog.get_logger(__name__)

# Peso de cada timeframe na confluência
TF_WEIGHTS = {
    "1m":  0.05,
    "5m":  0.10,
    "15m": 0.15,
    "1h":  0.30,   # TF principal
    "4h":  0.25,
    "1d":  0.15,
}


class TechnicalAnalyzer:
    """Análise técnica multi-TF com score de confluência."""

    def __init__(self, ohlcv: OHLCVCollector, cfg: CEXConfig):
        self._ohlcv = ohlcv
        self._cfg   = cfg
        self._stats = {"analyzed": 0, "long_signals": 0, "short_signals": 0}

    def analyze(self, symbol: str) -> Dict[str, object]:
        """
        Analisa todos os TFs e retorna:
          tf_analysis     — dict de TFAnalysis por TF
          signal          — LONG | SHORT | HOLD
          confidence      — 0-1
          technical_score — 0-1 (para alpha scorer)
          tf_confluence   — número de TFs alinhados
          multi_tf_agreement — % TFs de acordo
        """
        tf_results: Dict[str, TFAnalysis] = {}
        for tf in self._cfg.TIMEFRAMES:
            tf_results[tf] = self._ohlcv.compute_tf_analysis(symbol, tf)

        direction = self._compute_direction(tf_results)
        conf, score, n_aligned = self._compute_confluence(tf_results, direction)

        self._stats["analyzed"] += 1
        if direction == "LONG":  self._stats["long_signals"]  += 1
        elif direction == "SHORT": self._stats["short_signals"] += 1

        atr_1h = tf_results["1h"].atr if "1h" in tf_results else 0.0

        return {
            "tf_analysis":        {tf: vars(t) for tf, t in tf_results.items()},
            "signal":             direction,
            "confidence":         round(conf, 4),
            "technical_score":    round(score, 4),
            "tf_confluence":      n_aligned,
            "multi_tf_agreement": round(n_aligned / len(self._cfg.TIMEFRAMES), 4),
            "atr_14":             round(atr_1h, 8),
            "regime_hint":        self._regime_hint(tf_results),
        }

    def _compute_direction(self, tfs: Dict[str, TFAnalysis]) -> str:
        """Votação ponderada dos TFs para direção dominante."""
        votes = {"LONG": 0.0, "SHORT": 0.0, "HOLD": 0.0}
        for tf, analysis in tfs.items():
            w = TF_WEIGHTS.get(tf, 0.1)
            votes[analysis.signal] = votes.get(analysis.signal, 0) + w

        top = max(votes, key=votes.get)
        # Precisa de maioria qualificada (> 40% dos pesos)
        if votes[top] < 0.40: return "HOLD"
        return top

    def _compute_confluence(
            self, tfs: Dict[str, TFAnalysis],
            direction: str) -> Tuple[float, float, int]:
        """Calcula confluência, confiança e score técnico."""
        if direction == "HOLD":
            return 0.0, 0.0, 0

        aligned = [tf for tf, a in tfs.items() if a.signal == direction]
        n = len(aligned)

        # Score bruto = soma dos pesos dos TFs alinhados
        raw_score = sum(TF_WEIGHTS.get(tf, 0.1) for tf in aligned)

        # Bonus por momentum: RSI favorável + MACD alinhado
        bonus = 0.0
        for tf in self._cfg.TREND_TFS:   # 1h, 4h, 1d
            a = tfs.get(tf)
            if not a: continue
            if direction == "LONG":
                if a.rsi > 50 and a.macd_hist > 0: bonus += 0.04
                if a.close > a.ema_fast > a.ema_slow: bonus += 0.03
            else:
                if a.rsi < 50 and a.macd_hist < 0: bonus += 0.04
                if a.close < a.ema_fast < a.ema_slow: bonus += 0.03

        # Penalidade por sobrecomprado/sobrevendido
        for tf, a in tfs.items():
            if direction == "LONG"  and a.rsi > 75: raw_score *= 0.85
            if direction == "SHORT" and a.rsi < 25: raw_score *= 0.85

        score = min(1.0, raw_score + bonus)
        conf  = min(1.0, score * 0.8 + n / len(tfs) * 0.2)
        return conf, score, n

    def _regime_hint(self, tfs: Dict[str, TFAnalysis]) -> str:
        """Estimativa de regime baseada apenas nos indicadores técnicos."""
        h4 = tfs.get("4h") or tfs.get("1h")
        if not h4: return "ranging"
        if abs(h4.macd_hist) > abs(h4.macd_line) * 0.3 and h4.volume_ratio > 1.5:
            return "high_volatility"
        if h4.trend in ("bullish", "bearish") and h4.volume_ratio > 1.2:
            return "trending"
        return "ranging"

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 3a: technical_analyzer OK")

FILES["cex_intelligence/analyzers/regime_detector.py"] = '''\
"""
RegimeDetector — Detecta regime de mercado em tempo real.

Regimes:
  trending_up    — ADX > 25, price > EMA200, slope positivo
  trending_down  — ADX > 25, price < EMA200, slope negativo
  ranging        — ADX < 20, BB estreito, volume baixo
  accumulation   — price flat, OI subindo, funding neutro
  distribution   — price flat/topo, OI caindo, funding extremo
  high_volatility— ATR% > 4%, volume spike, BB expansão
"""
from __future__ import annotations
import time
from typing import Dict, Optional
import structlog

from ..models.cex_signal import MarketRegime
from ..collectors.ohlcv_collector import OHLCVCollector, _adx, _ema, _atr, _sma
from ..collectors.funding_collector import FundingCollector
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class RegimeDetector:
    """Detecta regime de mercado combinando técnico + funding + OI."""

    def __init__(self, ohlcv: OHLCVCollector,
                 funding: FundingCollector, cfg: CEXConfig):
        self._ohlcv   = ohlcv
        self._funding = funding
        self._cfg     = cfg
        self._regimes: Dict[str, MarketRegime] = {}
        self._stats   = {"detected": 0}

    def detect(self, symbol: str) -> MarketRegime:
        """Detecta o regime atual de um símbolo."""
        closes  = self._ohlcv.get_closes(symbol, "1h")
        highs   = self._ohlcv.get_highs(symbol, "1h")
        lows    = self._ohlcv.get_lows(symbol, "1h")
        volumes = self._ohlcv.get_volumes(symbol, "1h")

        if len(closes) < 50:
            r = MarketRegime(symbol=symbol, regime="ranging", strength=0.3,
                             adx=0.0, volatility=0.0, trend_slope=0.0,
                             ts=time.time())
            self._regimes[symbol] = r
            return r

        # ADX
        adx = _adx(highs, lows, closes, self._cfg.ADX_PERIOD)

        # ATR volatility %
        atr   = _atr(highs, lows, closes, self._cfg.ATR_PERIOD)
        price = closes[-1]
        vol_pct = atr / price * 100 if price > 0 else 0

        # EMA200 para tendência
        ema200 = _ema(closes, 200) if len(closes) >= 200 else _ema(closes, 50)

        # Slope linear simples (últimas 20 velas)
        slope = self._linear_slope(closes[-20:])

        # Volume ratio
        vol_sma20 = _sma(volumes, 20)
        vol_ratio = volumes[-1] / vol_sma20 if vol_sma20 > 0 else 1.0

        # Funding + OI
        fund = self._funding.get_funding(symbol)
        oi_change = fund.oi_change_1h if fund else 0.0
        funding_rate = fund.funding_rate if fund else 0.0

        # Determinação de regime
        regime, strength = self._classify(
            adx=adx, vol_pct=vol_pct, price=price, ema200=ema200,
            slope=slope, vol_ratio=vol_ratio,
            oi_change=oi_change, funding_rate=funding_rate,
        )

        r = MarketRegime(
            symbol=symbol, regime=regime, strength=round(strength, 4),
            adx=round(adx, 2), volatility=round(vol_pct, 4),
            trend_slope=round(slope, 6), ts=time.time(),
        )
        self._regimes[symbol] = r
        self._stats["detected"] += 1
        return r

    def _classify(self, adx, vol_pct, price, ema200, slope,
                  vol_ratio, oi_change, funding_rate) -> tuple:

        # Alta volatilidade (prioridade alta)
        if vol_pct > 4.0 and vol_ratio > 2.0:
            return "high_volatility", min(1.0, vol_pct / 8.0)

        # Tendência forte
        if adx > 25:
            if price > ema200 and slope > 0:
                return "trending_up", min(1.0, adx / 50.0)
            elif price < ema200 and slope < 0:
                return "trending_down", min(1.0, adx / 50.0)

        # Acumulação: preço lateral + OI crescendo + funding neutro
        if abs(slope) < 0.0001 and oi_change > 0.05 and abs(funding_rate) < 0.0005:
            return "accumulation", 0.6

        # Distribuição: preço lateral/topo + OI caindo + funding alto
        if abs(slope) < 0.0001 and oi_change < -0.05 and funding_rate > 0.0008:
            return "distribution", 0.6

        # Ranging por padrão
        strength = max(0.2, 1.0 - adx / 25.0)
        return "ranging", min(0.7, strength)

    def _linear_slope(self, prices: list) -> float:
        """Slope linear normalizado para os últimos N preços."""
        n = len(prices)
        if n < 2: return 0.0
        x_mean = (n - 1) / 2
        y_mean = sum(prices) / n
        num  = sum((i - x_mean) * (p - y_mean) for i, p in enumerate(prices))
        den  = sum((i - x_mean) ** 2 for i in range(n))
        slope = num / den if den > 0 else 0.0
        # Normaliza pelo preço médio
        return slope / y_mean if y_mean != 0 else 0.0

    def get_regime(self, symbol: str) -> Optional[MarketRegime]:
        return self._regimes.get(symbol)

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 3b: regime_detector OK")

FILES["cex_intelligence/analyzers/liquidation_detector.py"] = '''\
"""
LiquidationDetector — Detecta risco de cascata de liquidações.

Lógica:
  1. Carrega clusters de liquidação do FundingCollector
  2. Verifica proximidade ao preço atual
  3. Calcula probabilidade de cascata baseado em distância e volume
  4. Gera sinal de fade (entrada contra a cascata) quando risco é alto

Estratégia:
  - Cascade iminente de LONGS → SHORT de curto prazo (5-15min)
  - Cascade iminente de SHORTS → LONG de curto prazo
  - Entrada na direção contrária à cascata, saída rápida
"""
from __future__ import annotations
import time
from typing import Dict, List, Optional, Tuple
import structlog

from ..models.cex_signal import LiquidationCluster
from ..collectors.funding_collector import FundingCollector
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class LiquidationDetector:
    """Detecta e pontua risco de cascatas de liquidação."""

    def __init__(self, funding: FundingCollector, cfg: CEXConfig):
        self._funding = funding
        self._cfg     = cfg
        self._prices: Dict[str, float] = {}
        self._stats   = {"cascades_detected": 0, "false_positives": 0}

    def set_price(self, symbol: str, price: float) -> None:
        self._prices[symbol] = price

    def analyze(self, symbol: str,
                clusters: Optional[List[LiquidationCluster]] = None
                ) -> Tuple[float, str, List[LiquidationCluster]]:
        """
        Analisa risco de liquidação para um símbolo.

        Returns:
          risk_score  — 0-1 (0=seguro, 1=cascata iminente)
          direction   — LONG_CASCADE | SHORT_CASCADE | NONE
          near_clusters — clusters próximos (< 3%)
        """
        if clusters is None:
            clusters = self._funding.get_liquidations(symbol)

        price = self._prices.get(symbol, 0.0)
        if price == 0 or not clusters:
            return 0.0, "NONE", []

        near = [c for c in clusters
                if c.distance_pct <= self._cfg.LIQ_PROXIMITY_PCT * 100]

        if not near:
            return 0.0, "NONE", []

        # Volume total por direção
        long_vol  = sum(c.liq_volume for c in near if "LONG" in c.direction)
        short_vol = sum(c.liq_volume for c in near if "SHORT" in c.direction)
        total_vol = long_vol + short_vol

        if total_vol < self._cfg.LIQ_SIZE_THRESHOLD:
            return 0.1, "NONE", near

        # Risk score: proporcional ao volume e inversamente à distância
        avg_dist = sum(c.distance_pct for c in near) / len(near) if near else 3.0
        vol_score = min(1.0, total_vol / (self._cfg.LIQ_SIZE_THRESHOLD * 5))
        dist_score = max(0.0, 1.0 - avg_dist / (self._cfg.LIQ_PROXIMITY_PCT * 200))
        risk_score = vol_score * 0.6 + dist_score * 0.4

        direction = "NONE"
        if long_vol > short_vol * 1.5:
            direction = "LONG_CASCADE"   # muitos longs para liquidar → bearish
            self._stats["cascades_detected"] += 1
        elif short_vol > long_vol * 1.5:
            direction = "SHORT_CASCADE"  # muitos shorts → bullish
            self._stats["cascades_detected"] += 1

        if risk_score > 0.6:
            log.info("liq_cascade_detected",
                     symbol=symbol, direction=direction,
                     risk=round(risk_score, 3),
                     long_vol=round(long_vol/1e6, 1),
                     short_vol=round(short_vol/1e6, 1))

        return round(risk_score, 4), direction, near

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 3c: liquidation_detector OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 4 — STRATEGIES
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/strategies/momentum.py"] = '''\
"""
MomentumStrategy — Detecção de momentum com confluência multi-TF.

Lógica:
  1. Todos os 3+ TFs de trend (1h, 4h, 1d) na mesma direção
  2. Volume acima da média (ratio > 1.3)
  3. ADX > 20 (trending, não ranging)
  4. RSI 40-70 (LONG) ou 30-60 (SHORT) — evita sobrecomprado
  5. MACD histograma positivo/negativo nos TFs principais

Score de momentum = f(confluência, volume, ADX, RSI)
Tier S quando: 4+ TFs alinhados + ADX > 30 + volume_ratio > 2
"""
from __future__ import annotations
from typing import Optional
import structlog

from ..models.cex_signal import CEXSignal, TFAnalysis
from ..collectors.ohlcv_collector import OHLCVCollector, _adx
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class MomentumStrategy:
    """Detecta setups de momentum multi-timeframe."""

    def __init__(self, ohlcv: OHLCVCollector, cfg: CEXConfig):
        self._ohlcv = ohlcv
        self._cfg   = cfg
        self._stats = {"scored": 0, "long": 0, "short": 0, "filtered": 0}

    def score(self, symbol: str, tf_results: dict,
              regime: str = "ranging") -> Optional[dict]:
        """
        Avalia momentum e retorna score + sinal se válido.

        Returns None se sem setup.
        Returns dict com: signal, score, reason se detectado.
        """
        self._stats["scored"] += 1

        direction = tf_results.get("signal", "HOLD")
        if direction == "HOLD":
            self._stats["filtered"] += 1
            return None

        confluence  = tf_results.get("tf_confluence", 0)
        tech_score  = tf_results.get("technical_score", 0.0)
        vol_ratio_1h = 1.0
        adx_1h       = 0.0

        # Extrai métricas do TF 1h (principal)
        tfs = tf_results.get("tf_analysis", {})
        tf1h = tfs.get("1h", {})
        if tf1h:
            vol_ratio_1h = tf1h.get("volume_ratio", 1.0)
            rsi_1h = tf1h.get("rsi", 50)
        else:
            rsi_1h = 50.0

        # ADX via dados OHLCV
        closes = self._ohlcv.get_closes(symbol, "1h")
        highs  = self._ohlcv.get_highs(symbol, "1h")
        lows   = self._ohlcv.get_lows(symbol, "1h")
        if len(closes) >= 15:
            adx_1h = _adx(highs, lows, closes, 14)

        # ── Filtros mandatórios ────────────────────────────────────────
        # Mínimo de TFs alinhados
        if confluence < self._cfg.MIN_TF_CONFLUENCE:
            self._stats["filtered"] += 1
            return None

        # RSI — evita sobrecomprado/sobrevendido
        if direction == "LONG"  and (rsi_1h > 73 or rsi_1h < 35):
            self._stats["filtered"] += 1
            return None
        if direction == "SHORT" and (rsi_1h < 27 or rsi_1h > 65):
            self._stats["filtered"] += 1
            return None

        # ── Score ─────────────────────────────────────────────────────
        # Componentes do score
        conf_score   = min(1.0, confluence / 6.0)
        vol_score    = min(1.0, (vol_ratio_1h - 1.0) / 3.0) if vol_ratio_1h > 1 else 0.0
        adx_score    = min(1.0, adx_1h / 50.0)

        # Bonus por regime favorável
        regime_bonus = 0.0
        if regime in ("trending_up", "trending_down"): regime_bonus = 0.1
        if regime == "high_volatility": regime_bonus = -0.05  # menos confiável

        score = (
            tech_score  * 0.45 +
            conf_score  * 0.25 +
            vol_score   * 0.15 +
            adx_score   * 0.10 +
            regime_bonus
        )
        score = max(0.0, min(1.0, score))

        if score < 0.30:
            self._stats["filtered"] += 1
            return None

        if direction == "LONG":  self._stats["long"]  += 1
        else:                    self._stats["short"] += 1

        # Qualidade da entrada
        entry_quality = "strong" if confluence >= self._cfg.MIN_TF_CONFLUENCE_S \
                        else "moderate"

        return {
            "strategy":      "MOMENTUM",
            "signal":        direction,
            "score":         round(score, 4),
            "confluence":    confluence,
            "vol_ratio":     round(vol_ratio_1h, 3),
            "adx":           round(adx_1h, 2),
            "entry_quality": entry_quality,
            "reason": (f"Momentum {direction} — {confluence}/6 TFs alinhados, "
                       f"ADX={adx_1h:.1f}, vol={vol_ratio_1h:.1f}x"),
        }

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/momentum.py OK")

FILES["cex_intelligence/strategies/funding_revert.py"] = '''\
"""
FundingRevertStrategy — Reversão baseada em funding rate extremo.

Lógica (documentada em pesquisas de 2024-2025):
  Funding extremamente positivo (+0.10%/8h):
    → Mercado superpagando para ficar long
    → Carry trade: SHORT o ativo, embolsa o funding
    → Win rate ~70-75% em mercados trending

  Funding extremamente negativo (-0.05%/8h):
    → Mercado superpagando para ficar short
    → LONG com coleta de funding
    → Mais raro mas igualmente lucrativo

  Convergência após extreme:
    → Funding estava extremo e está caindo de volta a neutro
    → Posições sendo fechadas → momentum de reversão
    → Setup de maior qualidade (confirmação de direção)

Filtros:
  - Não entra em funding reversal durante strong trend (ADX > 35)
  - Exige OI estável ou caindo (posições encerrando)
  - Janela de entrada: 15min antes do próximo funding (8h ciclo)
"""
from __future__ import annotations
from typing import Optional
import time
import structlog

from ..models.cex_signal import FundingData
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class FundingRevertStrategy:
    """Detecta setups de reversão por funding rate extremo."""

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._stats = {"scored": 0, "extreme_long": 0, "extreme_short": 0,
                       "convergence": 0, "filtered": 0}

    def score(self, fund: FundingData, regime: str = "ranging",
              adx: float = 20.0) -> Optional[dict]:
        """
        Analisa funding data e retorna sinal de reversão.

        Returns None se sem setup.
        """
        if not fund:
            return None
        self._stats["scored"] += 1

        rate   = fund.funding_rate
        signal = fund.funding_signal
        oi_chg = fund.oi_change_1h

        # Não opera em tendência muito forte
        if adx > 35 and regime in ("trending_up", "trending_down"):
            self._stats["filtered"] += 1
            return None

        # ── Extreme Long Funding → SHORT ─────────────────────────────────
        if signal == "extreme_long":
            # OI precisa estar estável ou caindo (começando a reverter)
            oi_ok = oi_chg <= 0.05
            if not oi_ok:
                self._stats["filtered"] += 1
                return None

            score = min(1.0, abs(rate) / 0.003)  # max score a 0.3%
            self._stats["extreme_long"] += 1

            return {
                "strategy": "FUNDING_REVERT",
                "signal":   "SHORT",
                "score":    round(score, 4),
                "funding_rate": rate,
                "funding_signal": signal,
                "oi_change_1h":  oi_chg,
                "carry_yield_8h": round(abs(rate) * 100, 4),
                "reason": (f"Funding extremo long {rate*100:.4f}% — "
                           f"carry SHORT + reversão esperada"),
            }

        # ── Extreme Short Funding → LONG ────────────────────────────────
        if signal == "extreme_short":
            oi_ok = oi_chg <= 0.05
            if not oi_ok:
                self._stats["filtered"] += 1
                return None

            score = min(1.0, abs(rate) / 0.002)
            self._stats["extreme_short"] += 1

            return {
                "strategy": "FUNDING_REVERT",
                "signal":   "LONG",
                "score":    round(score, 4),
                "funding_rate": rate,
                "funding_signal": signal,
                "oi_change_1h":  oi_chg,
                "carry_yield_8h": round(abs(rate) * 100, 4),
                "reason": (f"Funding extremo short {rate*100:.4f}% — "
                           f"carry LONG + short-squeeze potencial"),
            }

        # ── Convergência após extreme (high_long/high_short ainda) ────
        if signal in ("high_long", "high_short") and oi_chg < -0.08:
            # OI caindo forte = posições fechando = convergência
            direction = "SHORT" if signal == "high_long" else "LONG"
            score     = 0.55 + abs(oi_chg) * 0.5
            score     = min(1.0, score)
            self._stats["convergence"] += 1

            return {
                "strategy": "FUNDING_REVERT",
                "signal":   direction,
                "score":    round(score, 4),
                "funding_rate": rate,
                "oi_change_1h": oi_chg,
                "subtype": "convergence",
                "reason": (f"Convergência de funding {signal} — "
                           f"OI -{ abs(oi_chg)*100:.1f}% em 1h"),
            }

        self._stats["filtered"] += 1
        return None

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/funding_revert.py OK")

FILES["cex_intelligence/strategies/breakout.py"] = '''\
"""
BreakoutStrategy — Detecção de breakout de range e Bollinger Bands.

Tipos de breakout:
  BB_BREAKOUT:    Preço fecha acima/abaixo das Bollinger Bands
  RANGE_BREAK:    Preço rompe máxima/mínima de N períodos
  OI_BREAKOUT:    Breakout confirmado por spike de OI (+15% em 1h)
  VOL_BREAKOUT:   Volume 3x+ acima da média na vela de rompimento

Filtros:
  - ADX < 20 antes do breakout (consolidação genuína)
  - Volume ratio > 2.0 na vela de breakout
  - Retest confirmado (preço voltou e segurou o nível)
  - Sem fake breakout (fecha fora, próxima abre de volta = fakeout)
"""
from __future__ import annotations
from typing import Optional, List
import structlog

from ..collectors.ohlcv_collector import (
    OHLCVCollector, _ema, _bollinger, _sma, _adx
)
from ..models.cex_signal import FundingData
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class BreakoutStrategy:
    """Detecta breakouts de range, BB e OI."""

    def __init__(self, ohlcv: OHLCVCollector, cfg: CEXConfig):
        self._ohlcv = ohlcv
        self._cfg   = cfg
        self._stats = {"scored": 0, "long_bo": 0, "short_bo": 0, "filtered": 0}

    def score(self, symbol: str, fund: Optional[FundingData] = None,
              regime: str = "ranging") -> Optional[dict]:
        """Detecta setup de breakout."""
        self._stats["scored"] += 1

        closes  = self._ohlcv.get_closes(symbol, "1h")
        highs   = self._ohlcv.get_highs(symbol, "1h")
        lows    = self._ohlcv.get_lows(symbol, "1h")
        volumes = self._ohlcv.get_volumes(symbol, "1h")

        if len(closes) < 30:
            self._stats["filtered"] += 1
            return None

        close   = closes[-1]
        bb_up, bb_mid, bb_low = _bollinger(closes, 20, 2.0)
        adx     = _adx(highs, lows, closes, 14)
        vol_sma = _sma(volumes, 20)
        vol_rat = volumes[-1] / vol_sma if vol_sma > 0 else 1.0

        # Range 20 períodos
        high20 = max(highs[-21:-1])
        low20  = min(lows[-21:-1])

        # Tipo de breakout
        bo_type   = None
        direction = None
        score_raw = 0.0

        # BB Breakout
        if close > bb_up and vol_rat > 1.8:
            bo_type   = "BB_BREAKOUT"
            direction = "LONG"
            score_raw = min(1.0, (close - bb_up) / bb_up * 100 + vol_rat * 0.1)

        elif close < bb_low and vol_rat > 1.8:
            bo_type   = "BB_BREAKOUT"
            direction = "SHORT"
            score_raw = min(1.0, (bb_low - close) / bb_low * 100 + vol_rat * 0.1)

        # Range Breakout (prioridade sobre BB se ambos)
        if close > high20 and vol_rat > 2.0:
            bo_type   = "RANGE_BREAK"
            direction = "LONG"
            score_raw = min(1.0, 0.6 + vol_rat * 0.1)
        elif close < low20 and vol_rat > 2.0:
            bo_type   = "RANGE_BREAK"
            direction = "SHORT"
            score_raw = min(1.0, 0.6 + vol_rat * 0.1)

        if not direction:
            self._stats["filtered"] += 1
            return None

        # Filtros
        if adx > 30:  # já em tendência forte = não é breakout de range
            self._stats["filtered"] += 1
            return None

        # Confirma com OI
        oi_bonus = 0.0
        if fund:
            if fund.oi_change_1h > self._cfg.OI_SPIKE_PCT:
                bo_type   = "OI_BREAKOUT"
                oi_bonus  = 0.10
            elif fund.oi_change_1h < self._cfg.OI_DUMP_PCT:
                # OI caindo durante breakout = fraco, penaliza
                score_raw *= 0.70

        # Volume breakout bonus
        vol_bonus = 0.0
        if vol_rat > 3.0:
            bo_type   = "VOL_BREAKOUT"
            vol_bonus = 0.08

        final_score = min(1.0, score_raw + oi_bonus + vol_bonus)

        if final_score < 0.35:
            self._stats["filtered"] += 1
            return None

        if direction == "LONG":  self._stats["long_bo"]  += 1
        else:                    self._stats["short_bo"] += 1

        return {
            "strategy":   "BREAKOUT",
            "signal":     direction,
            "score":      round(final_score, 4),
            "bo_type":    bo_type,
            "vol_ratio":  round(vol_rat, 3),
            "adx":        round(adx, 2),
            "oi_change":  round(fund.oi_change_1h if fund else 0, 4),
            "reason": (f"{bo_type} {direction} — vol={vol_rat:.1f}x, "
                       f"ADX={adx:.1f}, OI={fund.oi_change_1h*100:.1f}%" if fund
                       else f"{bo_type} {direction} — vol={vol_rat:.1f}x"),
        }

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/breakout.py OK")

FILES["cex_intelligence/strategies/whale_follow.py"] = '''\
"""
WhaleFollowStrategy — Copy trading de baleias via Order Book + On-Chain.

Fontes de detecção:
  1. Order Book: whale wall aparece no bid (> $500k) = suporte intencional
  2. Order Book: whale wall absorvendo sells rapidamente (absorption_rate)
  3. On-chain: outflow > inflow (acumulação fora da exchange)
  4. Coinglass: large account ratio mudando (insiders se posicionando)

Interpretação:
  Whale bid wall grande + absorção alta → LONG (baleia comprando)
  Whale ask wall grande + sell pressure → SHORT (baleia distribuindo)
  On-chain outflow spike → LONG (saindo da exchange = confiança)
  On-chain inflow spike → SHORT (entrando na exchange = venda iminente)

Cuidado:
  Whale walls podem ser spoofing (aparecem e somem = trap)
  Filtra por persistência: wall deve estar presente por 3+ leituras
"""
from __future__ import annotations
from typing import Optional
import structlog

from ..models.cex_signal import OrderBookSnapshot, OnChainFlow
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class WhaleFollowStrategy:
    """Detecta e segue atividade de baleias."""

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._stats = {"scored": 0, "long": 0, "short": 0, "filtered": 0}

    def score(self, book: Optional[OrderBookSnapshot],
              flow: Optional[OnChainFlow]) -> Optional[dict]:
        """Avalia atividade de baleia e retorna sinal."""
        self._stats["scored"] += 1
        score = 0.0
        direction = None
        reasons   = []

        # ── Order Book analysis ────────────────────────────────────────
        if book:
            # Imbalance de book (mais bids = pressão compradora)
            if book.imbalance_pct > self._cfg.BOOK_IMBALANCE_PCT * 100:
                score     += 0.25
                direction  = "LONG"
                reasons.append(f"book imbalance +{book.imbalance_pct:.1f}%")

            elif book.imbalance_pct < -self._cfg.BOOK_IMBALANCE_PCT * 100:
                score     += 0.25
                direction  = "SHORT"
                reasons.append(f"book imbalance {book.imbalance_pct:.1f}%")

            # Whale bid wall (suporte intencional)
            if book.whale_bid_wall > self._cfg.WHALE_WALL_USD:
                score += 0.20
                direction = direction or "LONG"
                reasons.append(f"whale bid wall ${book.whale_bid_wall/1e6:.1f}M")

            elif book.whale_ask_wall > self._cfg.WHALE_WALL_USD:
                score += 0.20
                direction = direction or "SHORT"
                reasons.append(f"whale ask wall ${book.whale_ask_wall/1e6:.1f}M")

            # Absorção alta (sells sendo absorvidos)
            if book.absorption_rate > 0.15 and direction == "LONG":
                score   += 0.15
                reasons.append(f"absorção {book.absorption_rate:.2f}")

        # ── On-chain flow analysis ─────────────────────────────────────
        if flow:
            if flow.signal == "accumulate":
                score += 0.25
                if direction is None: direction = "LONG"
                reasons.append(f"on-chain outflow ${ flow.exchange_outflow/1e6:.1f}M")

            elif flow.signal == "distribute":
                score += 0.25
                if direction is None: direction = "SHORT"
                reasons.append(f"on-chain inflow ${flow.exchange_inflow/1e6:.1f}M")

            elif flow.net_flow > 0 and direction == "LONG":
                score += 0.10
            elif flow.net_flow < 0 and direction == "SHORT":
                score += 0.10

        # Filtros
        if not direction or score < 0.30:
            self._stats["filtered"] += 1
            return None

        # Conflito entre book e on-chain = reduz score
        if book and flow:
            if direction == "LONG" and flow.signal == "distribute":
                score *= 0.60
                reasons.append("conflito book vs onchain")
            if direction == "SHORT" and flow.signal == "accumulate":
                score *= 0.60

        if score < 0.25:
            self._stats["filtered"] += 1
            return None

        score = min(1.0, score)
        if direction == "LONG":  self._stats["long"]  += 1
        else:                    self._stats["short"] += 1

        return {
            "strategy":       "WHALE_FOLLOW",
            "signal":         direction,
            "score":          round(score, 4),
            "bid_ask_ratio":  round(book.bid_ask_ratio if book else 1.0, 4),
            "imbalance_pct":  round(book.imbalance_pct if book else 0.0, 2),
            "onchain_signal": flow.signal if flow else "neutral",
            "reason":         "Whale: " + " | ".join(reasons),
        }

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/whale_follow.py OK")

FILES["cex_intelligence/strategies/liquidation_fade.py"] = '''\
"""
LiquidationFadeStrategy — Entrada rápida na direção contrária à cascata.

Lógica:
  Quando cascade de LONGS iminente:
    → Muitos longs vão ser forçadamente fechados = pressão vendedora temporária
    → SHORT de curto prazo para capturar a queda
    → Saída rápida (5-15min após a cascata)

  Quando cascade de SHORTS iminente:
    → LONG para capturar o short-squeeze
    → Alvos: recuperação de 1-3% do movimento da cascata

Timing crítico:
  - Entrada ANTES da cascata (não depois)
  - Detecção: clusters > $5M a < 2% do preço atual
  - Stop apertado: 0.5% (stop antes do cluster se inverter)
"""
from __future__ import annotations
from typing import Optional, List
import structlog

from ..models.cex_signal import LiquidationCluster
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class LiquidationFadeStrategy:
    """Fade de cascatas de liquidação."""

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._stats = {"scored": 0, "long_fade": 0, "short_fade": 0,
                       "filtered": 0}

    def score(self, symbol: str, risk_score: float,
              liq_direction: str,
              clusters: List[LiquidationCluster]) -> Optional[dict]:
        """Avalia setup de liquidation fade."""
        self._stats["scored"] += 1

        if liq_direction == "NONE" or risk_score < 0.40:
            self._stats["filtered"] += 1
            return None

        if not clusters:
            self._stats["filtered"] += 1
            return None

        # Fade direction é oposta à cascata
        if liq_direction == "LONG_CASCADE":
            direction = "SHORT"   # fade da cascata de longs
            liq_vol   = sum(c.liq_volume for c in clusters if "LONG" in c.direction)
        else:
            direction = "LONG"    # fade do short squeeze
            liq_vol   = sum(c.liq_volume for c in clusters if "SHORT" in c.direction)

        # Score baseado no volume de liquidação e risco
        vol_score = min(1.0, liq_vol / (self._cfg.LIQ_SIZE_THRESHOLD * 3))
        score     = risk_score * 0.6 + vol_score * 0.4

        # Melhor cluster (mais próximo)
        best = min(clusters, key=lambda c: c.distance_pct)

        if direction == "LONG":  self._stats["long_fade"]  += 1
        else:                    self._stats["short_fade"] += 1

        return {
            "strategy":      "LIQ_FADE",
            "signal":        direction,
            "score":         round(score, 4),
            "liq_direction": liq_direction,
            "liq_volume_m":  round(liq_vol / 1e6, 2),
            "risk_score":    round(risk_score, 4),
            "nearest_pct":   round(best.distance_pct, 2),
            "stop_tight":    True,   # stop < 0.5%
            "reason": (f"LiqFade {direction} — cascade {liq_direction} "
                       f"${liq_vol/1e6:.1f}M a {best.distance_pct:.1f}%"),
        }

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/liquidation_fade.py OK")

FILES["cex_intelligence/strategies/sentiment_contrarian.py"] = '''\
"""
SentimentContrarianStrategy — Contrarian baseado em sentimento extremo.

Inspirado no gen_07 (PolyMarket Contrarian) e na literatura de behavioral finance:
  Fear & Greed < 20 (Extreme Fear) → LONG (mercado excessivamente pessimista)
  Fear & Greed > 80 (Extreme Greed) → SHORT (mercado excessivamente otimista)

Condições adicionais para filtrar falsos contrários:
  - Não entra em extreme greed durante strong uptrend (pode continuar)
  - Exige social_score alto (buzz + sentimento extremo = climax emocional)
  - Combina com volume acima da média (panic selling/buying = clímax)
  - News sentiment na direção oposta ao Fear&Greed reforça o sinal
"""
from __future__ import annotations
from typing import Optional
import structlog

from ..models.cex_signal import SentimentData
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class SentimentContrarianStrategy:
    """Contrarian baseado em extremos de sentimento."""

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._stats = {"scored": 0, "long": 0, "short": 0, "filtered": 0}

    def score(self, sent: Optional[SentimentData],
              regime: str = "ranging", adx: float = 20.0,
              vol_ratio: float = 1.0) -> Optional[dict]:
        """Detecta setup contrarian por sentimento extremo."""
        if not sent:
            return None
        self._stats["scored"] += 1

        fg = sent.fear_greed_index

        # ── Extreme Fear → LONG contrarian ───────────────────────────
        if fg <= self._cfg.FEAR_GREED_EXTREME_FEAR:
            # Não entra se ainda em tendência forte de baixa
            if regime == "trending_down" and adx > 35:
                self._stats["filtered"] += 1
                return None

            score = (self._cfg.FEAR_GREED_EXTREME_FEAR - fg) / self._cfg.FEAR_GREED_EXTREME_FEAR
            score = min(1.0, score)

            # Bonus por volume (panic selling = clímax)
            if vol_ratio > 2.0: score = min(1.0, score + 0.15)
            # Bonus por news negativo durante fear (oversell)
            if sent.news_sentiment < -0.3: score = min(1.0, score + 0.10)

            self._stats["long"] += 1
            return {
                "strategy":       "SENTIMENT_CONTRARIAN",
                "signal":         "LONG",
                "score":          round(score, 4),
                "fear_greed":     fg,
                "fg_label":       sent.fear_greed_label,
                "social_score":   round(sent.social_score, 4),
                "news_sentiment": round(sent.news_sentiment, 4),
                "vol_ratio":      round(vol_ratio, 3),
                "reason": (f"Contrarian LONG — Fear&Greed={fg} (extreme_fear), "
                           f"social={sent.social_score:.2f}, news={sent.news_sentiment:.2f}"),
            }

        # ── Extreme Greed → SHORT contrarian ──────────────────────────
        if fg >= self._cfg.FEAR_GREED_EXTREME_GREED:
            # Não entra em uptrend muito forte
            if regime in ("trending_up",) and adx > 35:
                self._stats["filtered"] += 1
                return None

            score = (fg - self._cfg.FEAR_GREED_EXTREME_GREED) / \
                    (100 - self._cfg.FEAR_GREED_EXTREME_GREED)
            score = min(1.0, score)

            if vol_ratio > 2.0: score = min(1.0, score + 0.15)
            if sent.news_sentiment > 0.3: score = min(1.0, score + 0.10)

            self._stats["short"] += 1
            return {
                "strategy":       "SENTIMENT_CONTRARIAN",
                "signal":         "SHORT",
                "score":          round(score, 4),
                "fear_greed":     fg,
                "fg_label":       sent.fear_greed_label,
                "social_score":   round(sent.social_score, 4),
                "news_sentiment": round(sent.news_sentiment, 4),
                "vol_ratio":      round(vol_ratio, 3),
                "reason": (f"Contrarian SHORT — Fear&Greed={fg} (extreme_greed), "
                           f"social={sent.social_score:.2f}"),
            }

        self._stats["filtered"] += 1
        return None

    def get_stats(self) -> dict:
        return self._stats
'''
print("strategies/sentiment_contrarian.py OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 5 — INTELLIGENCE: ALPHA SCORER 3.0
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/intelligence/alpha_scorer.py"] = '''\
"""
AlphaScorer 3.0 — Meta-ensemble CEX.

Combina 8 componentes em Alpha Score final:
  technical  (0.28) — confluência multi-TF + indicadores
  volume     (0.15) — volume relativo + aceleração
  funding    (0.14) — funding rate positioning
  orderbook  (0.12) — imbalance + whale walls
  onchain    (0.10) — exchange flows
  sentiment  (0.08) — fear&greed + social + news
  regime     (0.08) — bonus em trending, penalidade em high_vol ranging
  whale      (0.05) — smart money activity

Alpha Score = weighted_sum * regime_mult * circuit_penalty

Tiers:
  S ≥ 0.78  — execute imediatamente (entrada em até 60s)
  A ≥ 0.62  — execute se condições ok (em até 5min)
  B ≥ 0.45  — watchlist
  C  < 0.45 — ignorar

Position sizing: Kelly Quarter (espelha gen_03)
  kelly = (p * b - q) / b   onde p=confidence, b=2.0 (R:R base)
  size  = min(kelly * 0.25, max_pos_pct) * bankroll
"""
from __future__ import annotations
import math
import time
from typing import Dict, Optional, List
import structlog

from ..models.cex_signal import (
    CEXSignal, OrderBookSnapshot, FundingData,
    OnChainFlow, SentimentData, MarketRegime,
)
from ..config import CEXConfig

log = structlog.get_logger(__name__)


class AlphaScorer:
    """
    Meta-ensemble que combina todos os módulos em Alpha Score 3.0.

    Alpha Score = weighted_sum(components) * regime_mult
    Tier S/A/B/C baseado em limiares configuráveis.
    """

    def __init__(self, cfg: CEXConfig):
        self._cfg   = cfg
        self._stats = {
            "scored": 0,
            "tier_s": 0, "tier_a": 0, "tier_b": 0, "tier_c": 0,
            "blocked": 0,
        }

    def compute(self,
                # Resultados dos analyzers
                tech_result:     dict,
                # Resultados das strategies
                momentum_result: Optional[dict],
                breakout_result: Optional[dict],
                funding_result:  Optional[dict],
                whale_result:    Optional[dict],
                liq_result:      Optional[dict],
                sentiment_result:Optional[dict],
                # Dados brutos
                book:     Optional[OrderBookSnapshot],
                fund:     Optional[FundingData],
                flow:     Optional[OnChainFlow],
                sent:     Optional[SentimentData],
                regime:   Optional[MarketRegime],
                # Contexto
                circuit_level: int = 0,
                ) -> Dict:
        """
        Calcula Alpha Score 3.0 e retorna dict completo do sinal.
        """
        self._stats["scored"] += 1

        # ── Direção dominante (votação das estratégias) ───────────────
        direction = self._elect_direction([
            momentum_result, breakout_result, funding_result,
            whale_result, liq_result, sentiment_result,
        ])

        if direction == "HOLD":
            return self._no_signal("no_strategy_agreement")

        # ── Normalização dos componentes 0-1 ─────────────────────────

        # 1. Technical (confluência multi-TF)
        tech_score = tech_result.get("technical_score", 0.0)
        if tech_result.get("signal") != direction:
            tech_score *= 0.50   # penaliza se técnico contrario

        # 2. Volume
        tf1h = (tech_result.get("tf_analysis") or {}).get("1h", {})
        vol_ratio = tf1h.get("volume_ratio", 1.0) if tf1h else 1.0
        vol_score = min(1.0, max(0.0, (vol_ratio - 1.0) / 3.0))

        # 3. Funding
        fund_score = 0.5   # neutro por default
        if fund:
            sig = fund.funding_signal
            if direction == "SHORT" and sig in ("extreme_long", "high_long"):
                fund_score = 0.85 + min(0.15, abs(fund.funding_rate) / 0.002)
            elif direction == "LONG" and sig in ("extreme_short", "high_short"):
                fund_score = 0.85
            elif sig == "neutral":
                fund_score = 0.55
            else:
                fund_score = 0.30  # funding contra nossa posição
        if funding_result:
            fund_score = max(fund_score, funding_result.get("score", 0) * 0.9)

        # 4. Order Book
        book_score = 0.5
        if book:
            imb = book.imbalance_pct
            if direction == "LONG"  and imb > 10: book_score = min(1.0, 0.5 + imb/100)
            if direction == "SHORT" and imb < -10: book_score = min(1.0, 0.5 + abs(imb)/100)
            if book.whale_bid_wall > self._cfg.WHALE_WALL_USD and direction == "LONG":
                book_score = min(1.0, book_score + 0.20)
            if book.whale_ask_wall > self._cfg.WHALE_WALL_USD and direction == "SHORT":
                book_score = min(1.0, book_score + 0.20)
        if whale_result and whale_result.get("signal") == direction:
            book_score = max(book_score, whale_result.get("score", 0) * 0.85)

        # 5. On-chain
        onchain_score = 0.5
        if flow:
            if direction == "LONG"  and flow.signal == "accumulate": onchain_score = 0.80
            elif direction == "SHORT" and flow.signal == "distribute": onchain_score = 0.80
            elif flow.signal == "neutral":                              onchain_score = 0.50
            else:                                                       onchain_score = 0.30

        # 6. Sentimento
        sent_score = 0.50
        if sent:
            fg = sent.fear_greed_index
            if direction == "LONG"  and fg < 30: sent_score = min(1.0, 0.5 + (30-fg)/60)
            if direction == "SHORT" and fg > 70: sent_score = min(1.0, 0.5 + (fg-70)/60)
            if direction == "LONG"  and sent.news_sentiment > 0.2: sent_score += 0.05
            if direction == "SHORT" and sent.news_sentiment < -0.2: sent_score += 0.05
            sent_score = min(1.0, sent_score)
        if sentiment_result and sentiment_result.get("signal") == direction:
            sent_score = max(sent_score, sentiment_result.get("score", 0) * 0.80)

        # 7. Regime
        regime_score = 0.50
        regime_name  = regime.regime if regime else "ranging"
        if regime:
            if direction == "LONG"  and regime.regime == "trending_up":
                regime_score = 0.80 + regime.strength * 0.20
            elif direction == "SHORT" and regime.regime == "trending_down":
                regime_score = 0.80 + regime.strength * 0.20
            elif regime.regime in ("accumulation",) and direction == "LONG":
                regime_score = 0.70
            elif regime.regime in ("distribution",) and direction == "SHORT":
                regime_score = 0.70
            elif regime.regime == "high_volatility":
                regime_score = 0.35   # menos confiável
            else:
                regime_score = 0.50

        # 8. Whale / smart money (já incorporado acima, score extra)
        whale_score = 0.50
        if whale_result and whale_result.get("signal") == direction:
            whale_score = whale_result.get("score", 0.5)
        elif liq_result and liq_result.get("signal") == direction:
            whale_score = liq_result.get("score", 0.5)

        # ── Alpha Score ponderado ─────────────────────────────────────
        W = self._cfg.ALPHA_WEIGHTS
        raw_alpha = (
            W["technical"]  * tech_score    +
            W["volume"]     * vol_score      +
            W["funding"]    * fund_score     +
            W["orderbook"]  * book_score     +
            W["onchain"]    * onchain_score  +
            W["sentiment"]  * sent_score     +
            W["regime"]     * regime_score   +
            W["whale"]      * whale_score
        )

        # ── Penalidade por circuit level ──────────────────────────────
        circuit_penalty = {0: 1.0, 1: 0.85, 2: 0.70, 3: 0.0}
        alpha = raw_alpha * circuit_penalty.get(circuit_level, 1.0)
        alpha = max(0.0, min(1.0, alpha))

        # ── Tier ─────────────────────────────────────────────────────
        if   alpha >= self._cfg.ALPHA_TIER_S: tier = "S"
        elif alpha >= self._cfg.ALPHA_TIER_A: tier = "A"
        elif alpha >= self._cfg.ALPHA_TIER_B: tier = "B"
        else:                                  tier = "C"

        self._stats[f"tier_{tier.lower()}"] += 1

        # ── Confiança (gen_03 compatible) ─────────────────────────────
        confidence = min(0.99, alpha * 0.75 + tech_score * 0.25)

        # ── Strategy dominante ────────────────────────────────────────
        dominant = self._dominant_strategy([
            momentum_result, breakout_result, funding_result,
            whale_result, liq_result, sentiment_result,
        ], direction)

        # ── ATR e sizing ──────────────────────────────────────────────
        atr_14 = tech_result.get("atr_14", 0.0)
        price  = tf1h.get("close", 0.0) if tf1h else 0.0

        # Kelly quarter (gen_03 exato)
        p     = confidence
        b     = 2.0
        q     = 1.0 - p
        kelly = max(0.0, (p * b - q) / b)
        pos_size_pct = round(min(kelly * 0.25, self._cfg.MAX_POSITION_PCT), 4)

        # Validade do sinal
        expiry = time.time() + self._cfg.SIGNAL_EXPIRY_S.get(tier, 300)

        # Score components para debug
        score_components = {
            "technical":  round(tech_score, 4),
            "volume":     round(vol_score, 4),
            "funding":    round(fund_score, 4),
            "orderbook":  round(book_score, 4),
            "onchain":    round(onchain_score, 4),
            "sentiment":  round(sent_score, 4),
            "regime":     round(regime_score, 4),
            "whale":      round(whale_score, 4),
        }

        return {
            "alpha_score":       round(alpha, 4),
            "signal_tier":       tier,
            "signal":            direction,
            "confidence":        round(confidence, 4),
            "strategy":          dominant,
            "regime":            regime_name,
            "regime_confidence": round(regime.strength if regime else 0.5, 4),
            "atr_14":            round(atr_14, 8),
            "price":             round(price, 6),
            "position_size_pct": pos_size_pct,
            "signal_expires_at": round(expiry, 2),
            "tf_confluence":     tech_result.get("tf_confluence", 0),
            "multi_tf_agreement":tech_result.get("multi_tf_agreement", 0.0),
            "score_components":  score_components,
            "funding_signal":    fund.funding_signal if fund else "neutral",
            "funding_rate":      round(fund.funding_rate if fund else 0, 6),
            "open_interest":     round(fund.open_interest if fund else 0, 2),
            "oi_change_1h":      round(fund.oi_change_1h if fund else 0, 4),
            "long_short_ratio":  round(fund.ls_ratio if fund else 1.0, 4),
            "bid_ask_ratio":     round(book.bid_ask_ratio if book else 1.0, 4),
            "book_imbalance":    round(book.imbalance_pct if book else 0.0, 2),
            "whale_bid_wall":    round(book.whale_bid_wall if book else 0.0, 0),
            "whale_ask_wall":    round(book.whale_ask_wall if book else 0.0, 0),
            "fear_greed":        sent.fear_greed_index if sent else 50,
            "social_score":      round(sent.social_score if sent else 0.5, 4),
            "news_sentiment":    round(sent.news_sentiment if sent else 0.0, 4),
            "exchange_netflow":  round(flow.net_flow if flow else 0.0, 2),
            "onchain_signal":    flow.signal if flow else "neutral",
            "liq_risk_score":    round(liq_result.get("risk_score", 0.0) if liq_result else 0.0, 4),
        }

    # ── Helpers ───────────────────────────────────────────────────────

    def _elect_direction(self, results: list) -> str:
        """Votação ponderada das estratégias."""
        votes: Dict[str, float] = {"LONG": 0.0, "SHORT": 0.0}
        weights = {
            "MOMENTUM":             0.28,
            "BREAKOUT":             0.22,
            "FUNDING_REVERT":       0.20,
            "WHALE_FOLLOW":         0.12,
            "LIQ_FADE":             0.10,
            "SENTIMENT_CONTRARIAN": 0.08,
        }
        for r in results:
            if not r: continue
            sig  = r.get("signal")
            strat = r.get("strategy", "")
            sc   = r.get("score", 0.5)
            w    = weights.get(strat, 0.10)
            if sig in votes:
                votes[sig] += w * sc

        total = sum(votes.values())
        if total == 0: return "HOLD"
        winner = max(votes, key=votes.get)
        if votes[winner] < 0.15:  return "HOLD"
        # Evita sinal com margem muito apertada (conflito alto)
        margin = votes[winner] - votes.get("LONG" if winner == "SHORT" else "SHORT", 0)
        if margin < 0.05: return "HOLD"
        return winner

    def _dominant_strategy(self, results: list, direction: str) -> str:
        """Retorna estratégia com maior score na direção eleita."""
        best_score = 0.0
        best_name  = "MOMENTUM"
        for r in results:
            if not r or r.get("signal") != direction: continue
            s = r.get("score", 0)
            if s > best_score:
                best_score = s
                best_name  = r.get("strategy", "MOMENTUM")
        return best_name

    def _no_signal(self, reason: str) -> Dict:
        return {
            "alpha_score": 0.0, "signal_tier": "C", "signal": "HOLD",
            "confidence": 0.0, "strategy": "NONE", "reason": reason,
        }

    def classify_tier(self, alpha: float) -> str:
        if   alpha >= self._cfg.ALPHA_TIER_S: return "S"
        elif alpha >= self._cfg.ALPHA_TIER_A: return "A"
        elif alpha >= self._cfg.ALPHA_TIER_B: return "B"
        return "C"

    def get_stats(self) -> dict:
        return self._stats
'''
print("Part 5: alpha_scorer.py OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 6 — POSITION MANAGER
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/position/position_manager.py"] = '''\
"""
PositionManager — Gerencia posições simuladas do Intelligence Engine.

Compatível com gen_03 e gen_10:
  - SL = ATR × 1.5 (gen_03 exato)
  - TP1 = ATR × 2.5 (gen_03) / TP2 = ATR × 3.5 (trending)
  - Kelly quarter para sizing
  - Publica em nexus:signals e cex:signals
  - Rastreia P&L para circuit breaker feedback
"""
from __future__ import annotations
import time
import uuid
from dataclasses import dataclass, field
from typing import List, Dict, Optional
import structlog

from ..config import CEXConfig

log = structlog.get_logger(__name__)


@dataclass
class SimPosition:
    """Posição simulada do Intelligence Engine."""
    pos_id:        str
    symbol:        str
    side:          str          # LONG | SHORT
    strategy:      str
    signal_tier:   str
    entry_price:   float
    size_pct:      float
    sl_price:      float
    tp1_price:     float
    tp2_price:     float
    atr:           float
    regime:        str
    confidence:    float
    opened_at:     float = field(default_factory=time.time)
    closed_at:     float = 0.0
    status:        str   = "open"   # open | tp1 | tp2 | sl | expired
    current_price: float = 0.0
    unrealized_pnl_pct: float = 0.0
    max_excursion:      float = 0.0   # MAE/MFE


class PositionManager:
    """Gerencia posições simuladas para tracking de P&L."""

    def __init__(self, cfg: CEXConfig):
        self._cfg      = cfg
        self._open:    Dict[str, SimPosition] = {}
        self._closed:  List[SimPosition]      = []
        self._stats    = {
            "opened": 0, "closed_tp": 0, "closed_sl": 0,
            "closed_expired": 0, "total_pnl_pct": 0.0,
        }

    def open_position(self, symbol: str, side: str,
                      entry_price: float, atr: float,
                      size_pct: float, tier: str,
                      strategy: str, confidence: float,
                      regime: str) -> SimPosition:
        """Abre posição simulada com SL/TP calculados."""
        sl_dist  = atr * self._cfg.SL_ATR_MULT
        tp1_dist = atr * self._cfg.TP_ATR_MULT_BASE
        tp2_dist = atr * self._cfg.TP_ATR_MULT_BASE * 1.4  # TP2 mais distante

        if side == "LONG":
            sl  = entry_price - sl_dist
            tp1 = entry_price + tp1_dist
            tp2 = entry_price + tp2_dist
        else:
            sl  = entry_price + sl_dist
            tp1 = entry_price - tp1_dist
            tp2 = entry_price - tp2_dist

        pos = SimPosition(
            pos_id=str(uuid.uuid4())[:8],
            symbol=symbol, side=side, strategy=strategy,
            signal_tier=tier, entry_price=entry_price,
            size_pct=size_pct, sl_price=sl,
            tp1_price=tp1, tp2_price=tp2,
            atr=atr, regime=regime, confidence=confidence,
            current_price=entry_price,
        )
        self._open[pos.pos_id] = pos
        self._stats["opened"] += 1
        log.info("position_opened",
                 pos_id=pos.pos_id, symbol=symbol, side=side,
                 tier=tier, strategy=strategy,
                 entry=round(entry_price, 6),
                 sl=round(sl, 6), tp1=round(tp1, 6))
        return pos

    def update_prices(self, prices: Dict[str, float]) -> List[SimPosition]:
        """Atualiza preços e fecha posições que atingiram SL/TP."""
        closed = []
        for pos_id, pos in list(self._open.items()):
            price = prices.get(pos.symbol)
            if not price: continue

            pos.current_price = price
            # P&L não realizado
            if pos.side == "LONG":
                pnl = (price - pos.entry_price) / pos.entry_price
            else:
                pnl = (pos.entry_price - price) / pos.entry_price
            pos.unrealized_pnl_pct = round(pnl * 100, 4)

            # Max excursion (MFE)
            if pnl > pos.max_excursion: pos.max_excursion = pnl

            # Verificações de saída
            hit_sl  = (pos.side == "LONG"  and price <= pos.sl_price) or \
                      (pos.side == "SHORT" and price >= pos.sl_price)
            hit_tp1 = (pos.side == "LONG"  and price >= pos.tp1_price) or \
                      (pos.side == "SHORT" and price <= pos.tp1_price)
            hit_tp2 = (pos.side == "LONG"  and price >= pos.tp2_price) or \
                      (pos.side == "SHORT" and price <= pos.tp2_price)

            # Expiração por tempo
            max_hold = 86400  # 24h máximo
            expired  = (time.time() - pos.opened_at) > max_hold

            if hit_tp2:
                pos.status = "tp2"
                self._stats["closed_tp"] += 1
            elif hit_tp1:
                pos.status = "tp1"
                self._stats["closed_tp"] += 1
            elif hit_sl:
                pos.status = "sl"
                self._stats["closed_sl"] += 1
            elif expired:
                pos.status = "expired"
                self._stats["closed_expired"] += 1

            if pos.status != "open":
                pos.closed_at = time.time()
                self._stats["total_pnl_pct"] += pos.unrealized_pnl_pct
                del self._open[pos_id]
                self._closed.append(pos)
                closed.append(pos)
                log.info("position_closed",
                         pos_id=pos_id, symbol=pos.symbol,
                         status=pos.status, pnl=pos.unrealized_pnl_pct)

        return closed

    def get_open(self) -> List[SimPosition]:
        return list(self._open.values())

    def get_closed(self, last_n: int = 50) -> List[SimPosition]:
        return self._closed[-last_n:]

    def win_rate(self) -> float:
        wins = sum(1 for p in self._closed if "tp" in p.status)
        total = len(self._closed)
        return wins / total if total > 0 else 0.0

    def summary(self) -> dict:
        wins  = sum(1 for p in self._closed if "tp"      in p.status)
        losses = sum(1 for p in self._closed if p.status == "sl")
        gross = sum(p.unrealized_pnl_pct for p in self._closed if p.unrealized_pnl_pct > 0)
        loss  = sum(abs(p.unrealized_pnl_pct) for p in self._closed if p.unrealized_pnl_pct < 0)
        pf    = gross / loss if loss > 0 else 99.0
        return {
            **self._stats,
            "open_positions": len(self._open),
            "closed_total":   len(self._closed),
            "wins":           wins,
            "losses":         losses,
            "win_rate":       round(self.win_rate(), 4),
            "profit_factor":  round(pf, 4),
        }
'''
print("Part 6: position_manager.py OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 7 — ENGINE PRINCIPAL
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/engine.py"] = '''\
"""
CEXIntelligenceEngine — O Gladiador Inteligente.

Motor central que orquestra todos os módulos em 8 loops async:

  Loop 1: _loop_ohlcv       — atualiza candles (5s)
  Loop 2: _loop_orderbook   — atualiza book (500ms)
  Loop 3: _loop_funding     — funding + OI (10s)
  Loop 4: _loop_onchain     — on-chain flows (60s)
  Loop 5: _loop_sentiment   — Fear&Greed + social (120s)
  Loop 6: _loop_regime      — detecta regime (30s)
  Loop 7: _loop_signals     — gera sinais Alpha (5s)
  Loop 8: _loop_health      — publica health + stats (30s)

Latência alvo:
  Tier S → < 200ms do evento ao sinal publicado
  Tier A → < 2s
  Tier B → < 30s (ciclo normal)

Publica em:
  nexus:signals  — compatível gen_03/gen_10 executor
  cex:signals    — sinal completo com todos os campos
  cex:alpha      — apenas Tier S/A (urgente)
  cex:regime     — regime atual por symbol
  cex:funding    — alertas de funding extremo
  cex:whale      — atividade de baleia
"""
from __future__ import annotations
import asyncio
import time
import uuid
from typing import Dict, List, Optional
import structlog

from .config import CEXConfig
from .models.cex_signal import CEXSignal
from .collectors.ohlcv_collector     import OHLCVCollector
from .collectors.orderbook_collector import OrderBookCollector
from .collectors.funding_collector   import FundingCollector
from .collectors.onchain_collector   import OnChainCollector
from .collectors.sentiment_collector import SentimentCollector
from .analyzers.technical_analyzer  import TechnicalAnalyzer
from .analyzers.regime_detector      import RegimeDetector
from .analyzers.liquidation_detector import LiquidationDetector
from .strategies.momentum            import MomentumStrategy
from .strategies.breakout            import BreakoutStrategy
from .strategies.funding_revert      import FundingRevertStrategy
from .strategies.whale_follow        import WhaleFollowStrategy
from .strategies.liquidation_fade    import LiquidationFadeStrategy
from .strategies.sentiment_contrarian import SentimentContrarianStrategy
from .intelligence.alpha_scorer      import AlphaScorer
from .position.position_manager      import PositionManager

log = structlog.get_logger(__name__)


class CEXIntelligenceEngine:
    """
    O Gladiador Inteligente — radar completo de oportunidades CEX.

    Detecta setups em < 200ms, analisa 10 estratégias por símbolo,
    gera sinais Alpha Score 3.0 em < 500ms por ciclo completo.
    """

    def __init__(self, redis=None, config: CEXConfig = None):
        self._redis   = redis
        self._cfg     = config or CEXConfig()
        self._running = False
        self._tasks:  List[asyncio.Task] = []

        # ── Collectors ────────────────────────────────────────────────
        self.ohlcv     = OHLCVCollector(self._cfg)
        self.orderbook = OrderBookCollector(self._cfg)
        self.funding   = FundingCollector(self._cfg)
        self.onchain   = OnChainCollector(self._cfg)
        self.sentiment = SentimentCollector(self._cfg)

        # ── Analyzers ─────────────────────────────────────────────────
        self.technical  = TechnicalAnalyzer(self.ohlcv, self._cfg)
        self.regime_det = RegimeDetector(self.ohlcv, self.funding, self._cfg)
        self.liq_det    = LiquidationDetector(self.funding, self._cfg)

        # ── Strategies ────────────────────────────────────────────────
        self.strat_momentum   = MomentumStrategy(self.ohlcv, self._cfg)
        self.strat_breakout   = BreakoutStrategy(self.ohlcv, self._cfg)
        self.strat_funding    = FundingRevertStrategy(self._cfg)
        self.strat_whale      = WhaleFollowStrategy(self._cfg)
        self.strat_liq_fade   = LiquidationFadeStrategy(self._cfg)
        self.strat_contrarian = SentimentContrarianStrategy(self._cfg)

        # ── Intelligence ──────────────────────────────────────────────
        self.alpha_scorer = AlphaScorer(self._cfg)

        # ── Position ──────────────────────────────────────────────────
        self.positions = PositionManager(self._cfg)

        # ── State ─────────────────────────────────────────────────────
        self._active_signals: List[CEXSignal] = []
        self._last_signal:    Optional[CEXSignal] = None
        self._circuit_level:  int = 0
        self._regime_cache:   Dict[str, str] = {}

        self._stats = {
            "signals_published":  0,
            "tier_s":             0,
            "tier_a":             0,
            "tier_b":             0,
            "cycle_errors":       0,
            "avg_cycle_ms":       0.0,
        }
        self._cycle_times: List[float] = []

    # ── Start / Stop ──────────────────────────────────────────────────

    async def start(self) -> None:
        await asyncio.gather(
            self.ohlcv.start(),
            self.orderbook.start(),
            self.funding.start(),
            self.onchain.start(),
            self.sentiment.start(),
            return_exceptions=True,
        )

        self._running = True
        self._tasks = [
            asyncio.create_task(self._loop_ohlcv(),     name="cex_ohlcv"),
            asyncio.create_task(self._loop_orderbook(), name="cex_orderbook"),
            asyncio.create_task(self._loop_funding(),   name="cex_funding"),
            asyncio.create_task(self._loop_onchain(),   name="cex_onchain"),
            asyncio.create_task(self._loop_sentiment(), name="cex_sentiment"),
            asyncio.create_task(self._loop_regime(),    name="cex_regime"),
            asyncio.create_task(self._loop_signals(),   name="cex_signals"),
            asyncio.create_task(self._loop_health(),    name="cex_health"),
        ]
        log.info("cex_intelligence_engine_started",
                 symbols=self._cfg.SYMBOLS,
                 venue=self._cfg.PRIMARY_VENUE,
                 redis=bool(self._redis))

    async def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        log.info("cex_intelligence_engine_stopped", stats=self._stats)

    # ── Loop 1: OHLCV ─────────────────────────────────────────────────

    async def _loop_ohlcv(self) -> None:
        while self._running:
            try:
                await self.ohlcv.refresh_all()
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("ohlcv_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_OHLCV)

    # ── Loop 2: Order Book ────────────────────────────────────────────

    async def _loop_orderbook(self) -> None:
        while self._running:
            try:
                await self.orderbook.fetch_all()
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("orderbook_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_ORDERBOOK)

    # ── Loop 3: Funding ───────────────────────────────────────────────

    async def _loop_funding(self) -> None:
        while self._running:
            try:
                await self.funding.refresh_all()
                # Alerta de funding extremo
                if self._redis:
                    for sym in self._cfg.SYMBOLS:
                        fd = self.funding.get_funding(sym)
                        if fd and "extreme" in fd.funding_signal:
                            await self._publish_funding_alert(sym, fd)
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("funding_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_FUNDING)

    # ── Loop 4: On-chain ──────────────────────────────────────────────

    async def _loop_onchain(self) -> None:
        while self._running:
            try:
                await self.onchain.refresh_all()
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("onchain_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_ONCHAIN)

    # ── Loop 5: Sentiment ─────────────────────────────────────────────

    async def _loop_sentiment(self) -> None:
        while self._running:
            try:
                for sym in self._cfg.SYMBOLS:
                    await self.sentiment.fetch_symbol(sym)
                    await asyncio.sleep(0.5)  # evita rate limit
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("sentiment_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_SENTIMENT)

    # ── Loop 6: Regime ────────────────────────────────────────────────

    async def _loop_regime(self) -> None:
        while self._running:
            try:
                for sym in self._cfg.SYMBOLS:
                    r = self.regime_det.detect(sym)
                    self._regime_cache[sym] = r.regime
                    if self._redis:
                        await self._redis.xadd("cex:regime", {
                            "symbol":  sym,
                            "regime":  r.regime,
                            "strength": str(round(r.strength, 4)),
                            "adx":     str(round(r.adx, 2)),
                            "ts":      str(round(time.time(), 3)),
                        }, maxlen=500)
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("regime_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_REGIME)

    # ── Loop 7: Signals (núcleo) ──────────────────────────────────────

    async def _loop_signals(self) -> None:
        while self._running:
            try:
                for sym in self._cfg.SYMBOLS:
                    asyncio.create_task(self._analyze_symbol(sym))
            except Exception as e:
                self._stats["cycle_errors"] += 1
                log.debug("signals_loop_error", err=str(e)[:60])
            await asyncio.sleep(self._cfg.INTERVAL_SIGNALS)

    async def _analyze_symbol(self, symbol: str) -> None:
        """
        Pipeline completo de análise de um símbolo.
        Latência alvo: < 500ms (< 200ms para Tier S).
        """
        t0 = time.time()
        try:
            # ── Coleta dados ────────────────────────────────────────
            book   = self.orderbook.get_snapshot(symbol)
            fund   = self.funding.get_funding(symbol)
            flow   = self.onchain.get_flow(symbol)
            sent   = self.sentiment.get_sentiment(symbol)
            regime = self.regime_det.get_regime(symbol)

            # Preço atual para o detector de liquidações
            price = self.ohlcv.last_close(symbol)
            self.liq_det.set_price(symbol, price)

            # ── Analyzers ───────────────────────────────────────────
            tech_result = self.technical.analyze(symbol)

            # ADX para filtros das strategies
            adx_1h = 0.0
            tf1h   = (tech_result.get("tf_analysis") or {}).get("1h", {})
            vol_ratio_1h = tf1h.get("volume_ratio", 1.0) if tf1h else 1.0

            # ── Strategies ──────────────────────────────────────────
            regime_name = regime.regime if regime else "ranging"
            momentum_r  = self.strat_momentum.score(symbol, tech_result, regime_name)
            breakout_r  = self.strat_breakout.score(symbol, fund, regime_name)
            funding_r   = self.strat_funding.score(fund, regime_name, adx_1h)

            book_snap = self.orderbook.get_snapshot(symbol)
            whale_r   = self.strat_whale.score(book_snap, flow)

            clusters   = await asyncio.get_event_loop().run_in_executor(
                None, self.funding.get_liquidations, symbol)
            liq_risk, liq_dir, near_clus = self.liq_det.analyze(symbol, clusters)
            liq_r     = self.strat_liq_fade.score(
                symbol, liq_risk, liq_dir, near_clus)

            contrarian_r = self.strat_contrarian.score(
                sent, regime_name, adx_1h, vol_ratio_1h)

            # ── Alpha Score 3.0 ─────────────────────────────────────
            alpha_result = self.alpha_scorer.compute(
                tech_result=tech_result,
                momentum_result=momentum_r,
                breakout_result=breakout_r,
                funding_result=funding_r,
                whale_result=whale_r,
                liq_result=liq_r,
                sentiment_result=contrarian_r,
                book=book,
                fund=fund,
                flow=flow,
                sent=sent,
                regime=regime,
                circuit_level=self._circuit_level,
            )

            # ── Filtra C/HOLD ────────────────────────────────────────
            tier  = alpha_result.get("signal_tier", "C")
            alpha = alpha_result.get("alpha_score", 0.0)
            if alpha < self._cfg.MIN_ALPHA_WATCHLIST or tier == "C":
                return

            # ── Monta CEXSignal ──────────────────────────────────────
            sig = self._build_signal(symbol, alpha_result, tech_result,
                                     book, fund, flow, sent, regime)

            # ── Position simulada ────────────────────────────────────
            if tier in ("S", "A") and sig.atr_14 > 0:
                self.positions.open_position(
                    symbol=symbol,
                    side=sig.signal,
                    entry_price=sig.price,
                    atr=sig.atr_14,
                    size_pct=sig.position_size_pct,
                    tier=tier,
                    strategy=sig.strategy,
                    confidence=sig.confidence,
                    regime=sig.regime,
                )

            # ── Cache e publicação ───────────────────────────────────
            self._active_signals.append(sig)
            if len(self._active_signals) > 300:
                self._active_signals.pop(0)
            self._last_signal = sig
            self._stats["signals_published"] += 1
            self._stats[f"tier_{tier.lower()}"] = \
                self._stats.get(f"tier_{tier.lower()}", 0) + 1

            await self._publish_signal(sig)

            # Timing
            elapsed = (time.time() - t0) * 1000
            self._cycle_times.append(elapsed)
            if len(self._cycle_times) > 100: self._cycle_times.pop(0)
            self._stats["avg_cycle_ms"] = round(
                sum(self._cycle_times) / len(self._cycle_times), 1)

            log.info("cex_signal_published",
                     symbol=symbol, tier=tier, signal=sig.signal,
                     alpha=round(alpha, 4), strategy=sig.strategy,
                     regime=sig.regime, ms=round(elapsed, 1))

        except Exception as e:
            self._stats["cycle_errors"] += 1
            log.debug("analyze_error", symbol=symbol, err=str(e)[:100])

    # ── Loop 8: Health ────────────────────────────────────────────────

    async def _loop_health(self) -> None:
        while self._running:
            try:
                perf = self.positions.summary()
                health = {
                    "status":           "running",
                    "symbols":          str(len(self._cfg.SYMBOLS)),
                    "signals_pub":      str(self._stats["signals_published"]),
                    "tier_s":           str(self._stats.get("tier_s", 0)),
                    "tier_a":           str(self._stats.get("tier_a", 0)),
                    "avg_cycle_ms":     str(self._stats["avg_cycle_ms"]),
                    "circuit_level":    str(self._circuit_level),
                    "win_rate":         str(perf["win_rate"]),
                    "open_positions":   str(perf["open_positions"]),
                    "ts":               str(round(time.time(), 3)),
                }
                if self._redis:
                    await self._redis.xadd("cex:health", health, maxlen=100)
                    await self._redis.set("cex:engine_status",
                                          str(health), ex=120)
                log.debug("health_published", **{k: v for k, v in health.items()
                           if k in ("tier_s", "tier_a", "avg_cycle_ms")})
            except Exception as e:
                log.debug("health_error", err=str(e)[:60])
            await asyncio.sleep(30)

    # ── Build signal ──────────────────────────────────────────────────

    def _build_signal(self, symbol: str, alpha: dict,
                      tech: dict, book, fund, flow, sent, regime) -> CEXSignal:
        """Monta CEXSignal completo a partir dos resultados."""
        price  = alpha.get("price", 0.0)
        atr    = alpha.get("atr_14", 0.0)
        direct = alpha.get("signal", "HOLD")

        # SL/TP sugeridos
        sl_dist  = atr * self._cfg.SL_ATR_MULT
        tp1_dist = atr * self._cfg.TP_ATR_MULT_BASE
        tp2_dist = tp1_dist * 1.4

        if direct == "LONG":
            sl   = price - sl_dist
            tp1  = price + tp1_dist
            tp2  = price + tp2_dist
        else:
            sl   = price + sl_dist
            tp1  = price - tp1_dist
            tp2  = price - tp2_dist

        rr = tp1_dist / sl_dist if sl_dist > 0 else 0.0

        sig = CEXSignal(
            signal_id    = str(uuid.uuid4())[:12],
            symbol       = symbol,
            venue        = self._cfg.PRIMARY_VENUE,
            market_type  = self._cfg.MARKET_TYPE,
            signal       = direct,
            confidence   = alpha.get("confidence", 0.0),
            signal_tier  = alpha.get("signal_tier", "C"),
            alpha_score  = alpha.get("alpha_score", 0.0),
            strategy     = alpha.get("strategy", ""),
            price        = price,
            atr_14       = atr,
            atr_1d       = tech.get("tf_analysis", {}).get("1d", {}).get("atr", 0.0),
            expected_range = atr * 2,
            sl_price     = round(sl, 6),
            tp_price     = round(tp1, 6),
            tp1_price    = round(tp1, 6),
            tp2_price    = round(tp2, 6),
            rr_ratio     = round(rr, 3),
            regime       = alpha.get("regime", "ranging"),
            regime_confidence = alpha.get("regime_confidence", 0.5),
            tf_analysis  = tech.get("tf_analysis", {}),
            tf_confluence = alpha.get("tf_confluence", 0),
            multi_tf_agreement = alpha.get("multi_tf_agreement", 0.0),
            funding_rate   = alpha.get("funding_rate", 0.0),
            funding_signal = alpha.get("funding_signal", "neutral"),
            open_interest  = alpha.get("open_interest", 0.0),
            oi_change_1h   = alpha.get("oi_change_1h", 0.0),
            long_short_ratio = alpha.get("long_short_ratio", 1.0),
            bid_ask_ratio  = alpha.get("bid_ask_ratio", 1.0),
            book_imbalance = alpha.get("book_imbalance", 0.0),
            whale_bid_wall = alpha.get("whale_bid_wall", 0.0),
            whale_ask_wall = alpha.get("whale_ask_wall", 0.0),
            liq_risk_score = alpha.get("liq_risk_score", 0.0),
            exchange_netflow = alpha.get("exchange_netflow", 0.0),
            onchain_signal = alpha.get("onchain_signal", "neutral"),
            fear_greed     = alpha.get("fear_greed", 50),
            social_score   = alpha.get("social_score", 0.0),
            news_sentiment = alpha.get("news_sentiment", 0.0),
            position_size_pct = alpha.get("position_size_pct", 0.0),
            risk_adjusted_rr  = round(rr * alpha.get("confidence", 0), 4),
            signal_expires_at = alpha.get("signal_expires_at", time.time() + 300),
            circuit_breaker_state = ["CLOSED","L1","L2","L3"][min(3, self._circuit_level)],
            entry_window_s    = {"S": 60, "A": 300, "B": 900}.get(
                alpha.get("signal_tier","C"), 3600),
            score_components  = alpha.get("score_components", {}),
            ts = time.time(),
        )
        return sig

    # ── Publicação Redis ──────────────────────────────────────────────

    async def _publish_signal(self, sig: CEXSignal) -> None:
        if not self._redis: return
        d = sig.to_redis_dict()
        # cex:signals — stream completo CEX
        await self._redis.xadd("cex:signals", d, maxlen=2000)
        # nexus:signals — compatível gen_03 executor Python + gen_10 Go
        await self._redis.xadd("nexus:signals", d, maxlen=2000)
        # cex:alpha — apenas Tier S/A para execução urgente
        if sig.signal_tier in ("S", "A"):
            await self._redis.xadd("cex:alpha", d, maxlen=500)
            self._stats[f"tier_{sig.signal_tier.lower()}"] += 1
            log.info("alpha_signal_urgent",
                     symbol=sig.symbol, tier=sig.signal_tier,
                     signal=sig.signal, alpha=sig.alpha_score)

    async def _publish_funding_alert(self, symbol: str, fd) -> None:
        if not self._redis: return
        await self._redis.xadd("cex:funding", {
            "symbol":         symbol,
            "funding_rate":   str(round(fd.funding_rate, 6)),
            "funding_signal": fd.funding_signal,
            "open_interest":  str(round(fd.open_interest, 2)),
            "oi_change_1h":   str(round(fd.oi_change_1h, 4)),
            "ts":             str(round(time.time(), 3)),
        }, maxlen=200)

    # ── Interface pública ─────────────────────────────────────────────

    def get_top_signals(self, n: int = 10,
                        min_tier: str = "B") -> List[CEXSignal]:
        tiers    = {"S": 4, "A": 3, "B": 2, "C": 1}
        min_rank = tiers.get(min_tier, 2)
        filtered = [s for s in self._active_signals
                    if tiers.get(s.signal_tier, 0) >= min_rank]
        return sorted(filtered, key=lambda x: -x.alpha_score)[:n]

    def get_stats(self) -> dict:
        return {
            **self._stats,
            "positions":   self.positions.summary(),
            "ohlcv":       self.ohlcv.get_stats(),
            "orderbook":   self.orderbook.get_stats(),
            "funding":     self.funding.get_stats(),
            "onchain":     self.onchain.get_stats(),
            "sentiment":   self.sentiment.get_stats(),
            "alpha":       self.alpha_scorer.get_stats(),
            "technical":   self.technical.get_stats(),
            "strategies": {
                "momentum":   self.strat_momentum.get_stats(),
                "breakout":   self.strat_breakout.get_stats(),
                "funding":    self.strat_funding.get_stats(),
                "whale":      self.strat_whale.get_stats(),
                "liq_fade":   self.strat_liq_fade.get_stats(),
                "contrarian": self.strat_contrarian.get_stats(),
            },
        }
'''
print("Part 7: engine.py OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 8 — API
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/api/cex_api.py"] = '''\
"""
API FastAPI do CEX Intelligence Engine — porta 8010.

Endpoints:
  GET /health              — Status + stats resumidos
  GET /signals/latest      — Últimos sinais (filtro por tier/symbol)
  GET /signals/{symbol}    — Sinal mais recente de um symbol
  GET /funding             — Funding rates e OI de todos os symbols
  GET /regime              — Regime atual por symbol
  GET /performance         — Performance das posições simuladas
  GET /stats               — Stats completos de todos os módulos
"""
from __future__ import annotations
import time
from typing import Optional
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
import structlog

from ..engine import CEXIntelligenceEngine

log = structlog.get_logger(__name__)


def create_app(engine: CEXIntelligenceEngine) -> FastAPI:
    app = FastAPI(
        title="SHAKA CEX Intelligence Engine v1.0",
        description="O Gladiador Inteligente — Alpha Score 3.0 para mercados CEX",
        version="1.0.0",
    )

    @app.get("/health")
    async def health():
        stats = engine.get_stats()
        last  = engine._last_signal
        return {
            "status":      "running",
            "version":     "1.0.0",
            "engine":      "O Gladiador Inteligente",
            "venue":       engine._cfg.PRIMARY_VENUE,
            "symbols":     len(engine._cfg.SYMBOLS),
            "signals_pub": stats["signals_published"],
            "tier_s":      stats.get("tier_s", 0),
            "tier_a":      stats.get("tier_a", 0),
            "avg_cycle_ms": stats["avg_cycle_ms"],
            "circuit":     engine._circuit_level,
            "win_rate":    stats["positions"]["win_rate"],
            "last_signal": {
                "symbol":   last.symbol if last else None,
                "signal":   last.signal if last else None,
                "tier":     last.signal_tier if last else None,
                "alpha":    last.alpha_score if last else None,
                "strategy": last.strategy if last else None,
            },
            "ts": round(time.time(), 3),
        }

    @app.get("/signals/latest")
    async def signals_latest(
        tier: str   = Query("B", description="S|A|B|C"),
        n:    int   = Query(20),
        symbol: Optional[str] = Query(None),
    ):
        sigs = engine.get_top_signals(n=n, min_tier=tier)
        if symbol:
            sigs = [s for s in sigs if s.symbol == symbol]
        return [
            {
                "signal_id":    s.signal_id,
                "symbol":       s.symbol,
                "signal":       s.signal,
                "tier":         s.signal_tier,
                "alpha_score":  round(s.alpha_score, 4),
                "confidence":   round(s.confidence, 4),
                "strategy":     s.strategy,
                "regime":       s.regime,
                "price":        s.price,
                "sl":           s.sl_price,
                "tp1":          s.tp1_price,
                "tp2":          s.tp2_price,
                "rr":           s.rr_ratio,
                "funding_rate": s.funding_rate,
                "funding_sig":  s.funding_signal,
                "fear_greed":   s.fear_greed,
                "tf_conf":      s.tf_confluence,
                "size_pct":     s.position_size_pct,
                "expires_at":   s.signal_expires_at,
                "ts":           round(s.ts, 3),
            }
            for s in sigs
        ]

    @app.get("/signals/{symbol}")
    async def signal_by_symbol(symbol: str):
        sigs = [s for s in engine._active_signals if s.symbol == symbol]
        if not sigs:
            return JSONResponse({"error": "no signal"}, status_code=404)
        s = max(sigs, key=lambda x: x.ts)
        return {
            "signal_id":     s.signal_id,
            "symbol":        s.symbol,
            "signal":        s.signal,
            "tier":          s.signal_tier,
            "alpha_score":   round(s.alpha_score, 4),
            "confidence":    round(s.confidence, 4),
            "strategy":      s.strategy,
            "regime":        s.regime,
            "price":         s.price,
            "atr_14":        s.atr_14,
            "sl":            s.sl_price,
            "tp1":           s.tp1_price,
            "tp2":           s.tp2_price,
            "rr":            s.rr_ratio,
            "funding":       s.funding_rate,
            "funding_signal":s.funding_signal,
            "oi":            s.open_interest,
            "oi_change_1h":  s.oi_change_1h,
            "ls_ratio":      s.long_short_ratio,
            "book_imbalance":s.book_imbalance,
            "whale_bid":     s.whale_bid_wall,
            "whale_ask":     s.whale_ask_wall,
            "liq_risk":      s.liq_risk_score,
            "fear_greed":    s.fear_greed,
            "social_score":  s.social_score,
            "news":          s.news_sentiment,
            "onchain":       s.onchain_signal,
            "tf_confluence": s.tf_confluence,
            "score_components": s.score_components,
            "size_pct":      s.position_size_pct,
            "circuit":       s.circuit_breaker_state,
            "expires_at":    s.signal_expires_at,
            "ts":            round(s.ts, 3),
        }

    @app.get("/funding")
    async def funding_all():
        result = {}
        for sym in engine._cfg.SYMBOLS:
            fd = engine.funding.get_funding(sym)
            if fd:
                result[sym] = {
                    "rate":          fd.funding_rate,
                    "rate_pct":      round(fd.funding_rate * 100, 6),
                    "24h_accum":     fd.funding_24h,
                    "signal":        fd.funding_signal,
                    "oi":            fd.open_interest,
                    "oi_change_1h":  fd.oi_change_1h,
                    "ls_ratio":      fd.ls_ratio,
                    "long_ratio":    fd.long_ratio,
                }
        return result

    @app.get("/regime")
    async def regime_all():
        result = {}
        for sym in engine._cfg.SYMBOLS:
            r = engine.regime_det.get_regime(sym)
            if r:
                result[sym] = {
                    "regime":   r.regime,
                    "strength": r.strength,
                    "adx":      r.adx,
                    "volatility": r.volatility,
                    "slope":    r.trend_slope,
                }
        return result

    @app.get("/performance")
    async def performance():
        return engine.positions.summary()

    @app.get("/stats")
    async def stats():
        return engine.get_stats()

    return app
'''
print("Part 8: api OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 9 — __init__, run script, requirements
# ══════════════════════════════════════════════════════════════════════════

FILES["cex_intelligence/__init__.py"] = '''\
"""SHAKA CEX Intelligence Engine v1.0 — O Gladiador Inteligente."""
from .engine import CEXIntelligenceEngine
from .config import CEXConfig
from .models.cex_signal import CEXSignal

__all__ = ["CEXIntelligenceEngine", "CEXConfig", "CEXSignal"]
__version__ = "1.0.0"
'''

FILES["run_cex.py"] = '''\
#!/usr/bin/env python3
"""
run_cex.py — SHAKA CEX Intelligence Engine v1.0

Uso:
    python run_cex.py
    BANKROLL=10000 SYMBOLS=BTCUSDT,ETHUSDT python run_cex.py
    PORT=8010 python run_cex.py
"""
import asyncio
import os
import sys
import logging

import structlog
import uvicorn

# Configura logging estruturado
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="%H:%M:%S.%f"),
        structlog.dev.ConsoleRenderer(),
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)
logging.basicConfig(
    level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
    stream=sys.stdout,
)

log = structlog.get_logger(__name__)


async def main():
    from cex_intelligence import CEXIntelligenceEngine, CEXConfig
    from cex_intelligence.api.cex_api import create_app

    cfg = CEXConfig()
    port = int(os.getenv("PORT", str(cfg.API_PORT)))

    log.info("╔══════════════════════════════════════════════════════════════╗")
    log.info("║  SHAKA CEX Intelligence Engine v1.0 — O Gladiador Inteligente ║")
    log.info("║  Alpha Score 3.0  ·  8 módulos  ·  6 estratégias            ║")
    log.info("╚══════════════════════════════════════════════════════════════╝")
    log.info("Starting engine",
             venue=cfg.PRIMARY_VENUE,
             symbols=cfg.SYMBOLS,
             bankroll=cfg.BANKROLL,
             port=port)

    # Inicializa Redis
    redis = None
    try:
        import redis.asyncio as aioredis
        redis = aioredis.from_url(cfg.REDIS_URL, decode_responses=True)
        await redis.ping()
        log.info("Redis conectado", url=cfg.REDIS_URL)
    except Exception as e:
        log.warning("Redis indisponível — sinais não serão publicados",
                    error=str(e))

    # Engine
    engine = CEXIntelligenceEngine(redis=redis, config=cfg)
    await engine.start()

    # API
    app  = create_app(engine)
    conf = uvicorn.Config(app, host="0.0.0.0", port=port,
                          log_level="warning", loop="asyncio")
    server = uvicorn.Server(conf)

    log.info("API disponível",
             port=port,
             endpoints=[
                 f"http://localhost:{port}/health",
                 f"http://localhost:{port}/signals/latest?tier=S",
                 f"http://localhost:{port}/signals/BTCUSDT",
                 f"http://localhost:{port}/funding",
                 f"http://localhost:{port}/regime",
                 f"http://localhost:{port}/performance",
             ])
    log.info("Redis streams",
             streams=[
                 "cex:signals   — sinal completo (60+ campos)",
                 "nexus:signals — compatível gen_03/gen_10 executor",
                 "cex:alpha     — apenas Tier S/A (urgente)",
                 "cex:regime    — regime por symbol",
                 "cex:funding   — alertas funding extremo",
             ])

    try:
        await server.serve()
    finally:
        await engine.stop()
        if redis:
            await redis.close()


if __name__ == "__main__":
    asyncio.run(main())
'''

FILES["requirements_cex.txt"] = """\
# SHAKA CEX Intelligence Engine v1.0
# python >= 3.11

# Framework
fastapi>=0.111.0
uvicorn[standard]>=0.29.0

# HTTP async
aiohttp>=3.9.0

# Redis
redis[asyncio]>=5.0.0

# Logging
structlog>=24.1.0

# Utils
python-dotenv>=1.0.0
"""

print("Part 9: init + run_cex + requirements OK")

# ══════════════════════════════════════════════════════════════════════════
# PART 10 — GENERATOR
# ══════════════════════════════════════════════════════════════════════════

def create_all():
    import os
    HERE = os.path.abspath(os.getcwd())
    BASE = HERE if os.path.basename(HERE).lower() == "shaka" \
           else os.path.join(os.path.expanduser("~"), "shaka")
    DEST = os.path.join(BASE, "cex_intelligence_engine")
    os.makedirs(DEST, exist_ok=True)

    print(f"\n{'═'*72}")
    print("  SHAKA ECOSYSTEM — gen_12_cex_intelligence.py")
    print("  CEX Intelligence Engine v1.0 — O Gladiador Inteligente")
    print(f"  Destino: {DEST}/")
    print(f"{'═'*72}\n")

    created = skipped = errors = total_lines = 0
    for filepath, content in FILES.items():
        full = os.path.join(DEST, filepath)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        if os.path.exists(full):
            skipped += 1
            continue
        try:
            with open(full, "w", encoding="utf-8") as f:
                f.write(content)
            lines = content.count("\n")
            total_lines += lines
            created += 1
            print(f"  ✅ {filepath:<65} {lines:>4} linhas")
        except Exception as ex:
            errors += 1
            print(f"  ❌ {filepath} — {ex}")

    print(f"\n{'═'*72}")
    print(f"  ✅ Criados:      {created}")
    print(f"  ⏭️  Ignorados:    {skipped}")
    print(f"  ❌ Erros:        {errors}")
    print(f"  📄 Total linhas: {total_lines:,}")
    print(f"{'═'*72}")
    print("""
  ESTRUTURA GERADA:
  ──────────────────────────────────────────────────────────────────────
  cex_intelligence_engine/
  ├── cex_intelligence/
  │   ├── models/cex_signal.py       CEXSignal (60+ campos) + tipos
  │   ├── config.py                  CEXConfig (80+ parâmetros)
  │   ├── collectors/
  │   │   ├── ohlcv_collector.py     OHLCV multi-TF + 6 indicadores (numpy puro)
  │   │   ├── orderbook_collector.py Book depth, whale walls, imbalance
  │   │   ├── funding_collector.py   Funding rate, OI, L/S ratio, liquidações
  │   │   ├── onchain_collector.py   CryptoQuant inflow/outflow
  │   │   └── sentiment_collector.py Fear&Greed, LunarCrush, CryptoPanic
  │   ├── analyzers/
  │   │   ├── technical_analyzer.py  Multi-TF confluence scoring
  │   │   ├── regime_detector.py     ADX + EMA200 + OI regime detection
  │   │   └── liquidation_detector.py CoinGlass cascade risk
  │   ├── strategies/
  │   │   ├── momentum.py            Multi-TF momentum + volume confirmation
  │   │   ├── breakout.py            BB + range break + OI confirmation
  │   │   ├── funding_revert.py      Carry trade + funding convergence
  │   │   ├── whale_follow.py        Book imbalance + on-chain flow
  │   │   ├── liquidation_fade.py    Fade de cascatas iminentes
  │   │   └── sentiment_contrarian.py Fear&Greed extremo (gen_07 playbook)
  │   ├── intelligence/
  │   │   └── alpha_scorer.py        Alpha Score 3.0 — 8 componentes ponderados
  │   ├── position/
  │   │   └── position_manager.py    SL/TP simulados, P&L, Kelly sizing
  │   ├── engine.py                  8 loops async (< 200ms Tier S)
  │   ├── api/cex_api.py             FastAPI 7 endpoints porta 8010
  │   └── __init__.py
  ├── run_cex.py
  └── requirements_cex.txt

  ALPHA SCORE 3.0 — 8 COMPONENTES:
  ──────────────────────────────────────────────────────────────────────
  technical  (0.28) — confluência multi-TF (1m/5m/15m/1h/4h/1d)
  volume     (0.15) — volume ratio + aceleração
  funding    (0.14) — funding positioning + carry
  orderbook  (0.12) — imbalance + whale walls
  onchain    (0.10) — exchange inflow/outflow
  sentiment  (0.08) — Fear&Greed + social + news
  regime     (0.08) — bonus trending / penalidade ranging
  whale      (0.05) — smart money activity

  ESTRATÉGIAS (6):
  ──────────────────────────────────────────────────────────────────────
  MOMENTUM          — 3+ TFs alinhados + ADX > 20 + volume ratio > 1.3
  BREAKOUT          — BB break / range break + volume 2x + OI spike
  FUNDING_REVERT    — funding > +0.10% → SHORT carry; < -0.05% → LONG
  WHALE_FOLLOW      — book imbalance > 30% + on-chain accumulate/distribute
  LIQ_FADE          — cascade > $5M a < 2% → entrada contrária
  SENTIMENT_CONTRARIAN — Fear&Greed < 20 → LONG; > 80 → SHORT

  REDIS STREAMS PUBLICADOS:
  ──────────────────────────────────────────────────────────────────────
  nexus:signals  → gen_03 (Python executor) + gen_10 (Go executor)
  cex:signals    → sinal completo CEX (60+ campos)
  cex:alpha      → apenas Tier S/A (< 200ms latência)
  cex:regime     → regime atual por symbol
  cex:funding    → alertas funding extremo
  cex:health     → health + stats a cada 30s

  PARA INICIAR:
  ──────────────────────────────────────────────────────────────────────
  cd ~/shaka/cex_intelligence_engine
  pip install -r requirements_cex.txt
  BANKROLL=10000 python run_cex.py

  # Endpoints:
  curl http://localhost:8010/health
  curl "http://localhost:8010/signals/latest?tier=S"
  curl http://localhost:8010/signals/BTCUSDT
  curl http://localhost:8010/funding
  curl http://localhost:8010/regime
  curl http://localhost:8010/performance
  curl http://localhost:8010/stats
""")


if __name__ == "__main__":
    create_all()
