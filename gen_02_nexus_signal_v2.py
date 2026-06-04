#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════════════╗
║    NEXUS 2.0 — gen_02_nexus_signal_v2.py                               ║
║    Signal Engine com TimeSeal 2.0 + Circuit Breaker + Drift Detection  ║
║    Conectado a NOVA (Go) via Redis Streams + gRPC + ZeroMQ             ║
╚══════════════════════════════════════════════════════════════════════════╝

MELHORIAS vs v1.0:
  ┌─────────────────────────────────────────────────────────────────────┐
  │ A) TimeSeal 2.0 (+14 novos campos: signal_id, liquidity, slippage,  │
  │    hold_time, decay_rate, funding_rate, whale_detection, ...)       │
  │ B) Circuit Breaker (drift > 0.4 → pausa, latency > 500ms → reduz)  │
  │ C) Health Check avançado (freshness, drift, feature_quality, ...)   │
  │ D) Drift Detector (PSI + KL-Divergence com auto-retrain trigger)    │
  │ E) Liquidity Scorer (spread proxy + volume depth + slippage est.)   │
  │ F) Funding Rate Tracker (perps: custo de carry + pressão)           │
  │ G) Whale Detector (cluster de ordens grandes + delta acumulado)     │
  │ H) Economic Calendar (macro events proximity em minutos)            │
  │ I) Multi-TF Fusion melhorada (agreement score + conflict detection) │
  │ J) Online Learning (incremental fit com river/sklearn partial_fit)  │
  │ K) ZeroMQ Bridge (pub/sub ultra-rápido para NOVA Go)                │
  │ L) Confidence Decay (score cai por tempo + regime change)           │
  │ M) Alternative Signals (FGI, RSI cross-asset, open interest)        │
  │ N) Signal ID + Tracing (UUID + maestro_session_id)                  │
  └─────────────────────────────────────────────────────────────────────┘

Python 3.11 | FastAPI 8001 | Redis Streams | ZeroMQ PUB 5557 | gRPC 50052
"""

import os

FILES = {}

# ══════════════════════════════════════════════════════════════════════════
# nexus/__init__.py
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/__init__.py"] = '''\
"""
NEXUS 2.0 Signal Engine — Motor de sinais do ecossistema Shaka.
Análise de mercado 24/7 | ML Ensemble | Circuit Breaker | TimeSeal 2.0.

Portas:
  8001 — FastAPI REST
  5557 — ZeroMQ PUB (ultra-baixa latência para NOVA Go)
  50052 — gRPC (RPC tipado para NOVA Go)

Redis Streams: nexus:signals, nexus:regime, nexus:health
"""
from .nexus_engine import NexusEngine
from .signal_api import create_nexus_app

__all__ = ["NexusEngine", "create_nexus_app"]
__version__ = "2.0.0"
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/drift_detector.py — NOVO: PSI + KL-Divergence
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/drift_detector.py"] = '''\
"""
NEXUS 2.0 — Drift Detector
Detecta concept drift e feature drift usando PSI + KL-Divergence.
Dispara auto-retrain quando drift ultrapassa thresholds.
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import time
import structlog

log = structlog.get_logger(__name__)


@dataclass
class DriftReport:
    timestamp: float
    overall_score: float          # 0.0 = estável, 1.0 = drift total
    psi_scores: Dict[str, float]  # PSI por feature
    kl_scores:  Dict[str, float]  # KL divergence por feature
    drifted_features: List[str]   # Features com drift crítico
    retrain_recommended: bool
    severity: str                 # "none" | "mild" | "moderate" | "severe"
    details: Dict = field(default_factory=dict)


class DriftDetector:
    """
    Detecta drift estatístico entre distribuição de referência e corrente.

    PSI (Population Stability Index):
      < 0.10 → Sem mudança
      0.10-0.25 → Mudança moderada
      > 0.25 → Mudança significativa (retrain!)

    KL Divergence:
      < 0.05 → Estável
      > 0.20 → Drift severo
    """

    PSI_THRESHOLD_WARN   = 0.10
    PSI_THRESHOLD_RETRAIN = 0.25
    KL_THRESHOLD_WARN    = 0.05
    KL_THRESHOLD_RETRAIN = 0.20
    OVERALL_RETRAIN_THRESHOLD = 0.40  # Circuit breaker threshold

    def __init__(self, window_reference: int = 1000, window_current: int = 200,
                 bins: int = 10):
        self._ref_data: Dict[str, np.ndarray] = {}       # distribuição de referência
        self._current_buffer: Dict[str, deque] = {}       # janela corrente
        self._window_ref = window_reference
        self._window_cur = window_current
        self._bins = bins
        self._last_report: Optional[DriftReport] = None
        self._last_check: float = 0.0
        self._check_interval = 300  # verificar a cada 5min
        self._retrain_count = 0
        self._initialized = False

    def update_reference(self, df: pd.DataFrame, feature_cols: List[str]) -> None:
        """Define a distribuição de referência (treino inicial)."""
        for col in feature_cols:
            if col in df.columns:
                vals = df[col].replace([np.inf, -np.inf], np.nan).dropna().values
                if len(vals) > 20:
                    self._ref_data[col] = vals[-self._window_ref:]
        self._initialized = len(self._ref_data) > 0
        log.info("drift_reference_set", features=len(self._ref_data))

    def push_row(self, row: Dict[str, float]) -> None:
        """Alimenta uma nova observação no buffer corrente."""
        for col, val in row.items():
            if col in self._ref_data:
                if col not in self._current_buffer:
                    self._current_buffer[col] = deque(maxlen=self._window_cur)
                if np.isfinite(val):
                    self._current_buffer[col].append(val)

    def check(self, force: bool = False) -> Optional[DriftReport]:
        """Verifica drift. Retorna DriftReport ou None se ainda não é hora."""
        now = time.time()
        if not force and now - self._last_check < self._check_interval:
            return self._last_report
        if not self._initialized:
            return None

        # Precisa de dados suficientes
        min_samples = min(len(v) for v in self._current_buffer.values()) if self._current_buffer else 0
        if min_samples < 30:
            return None

        psi_scores: Dict[str, float] = {}
        kl_scores:  Dict[str, float] = {}
        drifted    : List[str]        = []

        for col in self._ref_data:
            if col not in self._current_buffer or len(self._current_buffer[col]) < 20:
                continue
            ref = self._ref_data[col]
            cur = np.array(list(self._current_buffer[col]))

            psi = self._compute_psi(ref, cur)
            kl  = self._compute_kl(ref, cur)

            psi_scores[col] = round(psi, 4)
            kl_scores[col]  = round(kl, 4)

            if psi > self.PSI_THRESHOLD_RETRAIN or kl > self.KL_THRESHOLD_RETRAIN:
                drifted.append(col)

        # Score geral (média ponderada das features mais importantes)
        if not psi_scores:
            return None

        overall = np.mean(list(psi_scores.values())) / self.PSI_THRESHOLD_RETRAIN
        overall = float(np.clip(overall, 0.0, 1.0))

        severity = (
            "severe"   if overall > 0.8  else
            "moderate" if overall > 0.5  else
            "mild"     if overall > 0.2  else
            "none"
        )
        retrain = overall > self.OVERALL_RETRAIN_THRESHOLD or len(drifted) > 5

        if retrain:
            self._retrain_count += 1
            log.warning("drift_retrain_recommended",
                        score=f"{overall:.3f}", drifted=drifted[:5], severity=severity)

        report = DriftReport(
            timestamp=now,
            overall_score=round(overall, 4),
            psi_scores=dict(sorted(psi_scores.items(), key=lambda x: -x[1])[:20]),
            kl_scores=dict(sorted(kl_scores.items(),  key=lambda x: -x[1])[:20]),
            drifted_features=drifted,
            retrain_recommended=retrain,
            severity=severity,
            details={"retrain_count": self._retrain_count, "features_tracked": len(psi_scores)},
        )
        self._last_report = report
        self._last_check  = now
        return report

    @staticmethod
    def _compute_psi(expected: np.ndarray, actual: np.ndarray,
                     bins: int = 10) -> float:
        """Population Stability Index."""
        try:
            bin_edges = np.percentile(expected, np.linspace(0, 100, bins + 1))
            bin_edges = np.unique(bin_edges)
            if len(bin_edges) < 3:
                return 0.0
            exp_counts = np.histogram(expected, bins=bin_edges)[0] + 1e-6
            act_counts = np.histogram(actual,   bins=bin_edges)[0] + 1e-6
            exp_pct = exp_counts / exp_counts.sum()
            act_pct = act_counts / act_counts.sum()
            psi = np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct))
            return float(np.clip(abs(psi), 0.0, 10.0))
        except Exception:
            return 0.0

    @staticmethod
    def _compute_kl(p: np.ndarray, q: np.ndarray, bins: int = 20) -> float:
        """KL Divergence."""
        try:
            all_data = np.concatenate([p, q])
            bin_edges = np.linspace(all_data.min(), all_data.max(), bins + 1)
            p_hist = np.histogram(p, bins=bin_edges)[0].astype(float) + 1e-9
            q_hist = np.histogram(q, bins=bin_edges)[0].astype(float) + 1e-9
            p_hist /= p_hist.sum()
            q_hist /= q_hist.sum()
            kl = np.sum(p_hist * np.log(p_hist / q_hist))
            return float(np.clip(abs(kl), 0.0, 10.0))
        except Exception:
            return 0.0

    def get_score(self) -> float:
        """Retorna o score de drift atual [0, 1]."""
        if self._last_report is None:
            return 0.0
        return self._last_report.overall_score

    @property
    def initialized(self) -> bool:
        return self._initialized
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/circuit_breaker.py — NOVO: proteção contra sinais degradados
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/circuit_breaker.py"] = '''\
"""
NEXUS 2.0 — Circuit Breaker
Protege contra sinais degradados em condições adversas.

Estados:
  CLOSED   → Normal, sinais publicados
  OPEN     → Pausa total, nenhum sinal
  HALF_OPEN → Teste: publica com confidence reduzida

Triggers:
  - Model drift > 0.4 → OPEN por 30min
  - Exchange latency > 500ms → confidence -50%
  - Consecutive losses > 5 → requer aprovação manual
  - Data freshness > 60s → OPEN imediato
  - Error rate > 20% (5min) → OPEN por 15min
"""
from __future__ import annotations
import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional
import structlog

log = structlog.get_logger(__name__)


class CBState(Enum):
    CLOSED    = "closed"     # Normal
    OPEN      = "open"       # Parado
    HALF_OPEN = "half_open"  # Testando


@dataclass
class CBStatus:
    state: str
    reason: str
    opened_at: Optional[float]
    reopen_at: Optional[float]
    consecutive_losses: int
    confidence_multiplier: float    # 1.0 = normal, 0.5 = reduzido
    requires_approval: bool
    trip_count: int
    last_trip_reason: str


class CircuitBreaker:
    """
    Circuit Breaker multi-condição para o pipeline de sinais.
    Thread-safe com asyncio.Lock.
    """

    def __init__(self,
                 drift_threshold: float = 0.40,
                 latency_ms_threshold: float = 500.0,
                 consecutive_loss_limit: int = 5,
                 freshness_limit_s: float = 60.0,
                 error_rate_limit: float = 0.20,
                 pause_minutes: float = 30.0):

        self._state = CBState.CLOSED
        self._reason = ""
        self._opened_at: Optional[float] = None
        self._reopen_at: Optional[float] = None
        self._pause_s = pause_minutes * 60

        # Thresholds
        self._drift_thr      = drift_threshold
        self._latency_thr    = latency_ms_threshold
        self._loss_limit     = consecutive_loss_limit
        self._freshness_lim  = freshness_limit_s
        self._error_rate_lim = error_rate_limit

        # Contadores
        self._consecutive_losses = 0
        self._requires_approval  = False
        self._confidence_mult    = 1.0
        self._trip_count         = 0
        self._last_trip_reason   = ""

        # Error rate tracking (janela 5min)
        self._error_window: List[float] = []
        self._request_count = 0

        # Listeners
        self._on_trip:   List[Callable] = []
        self._on_reset:  List[Callable] = []

        self._lock = asyncio.Lock()

    # ── Checks individuais ────────────────────────────────────────────

    async def check_drift(self, drift_score: float) -> bool:
        """Verifica drift do modelo. Retorna True se OK."""
        if drift_score > self._drift_thr:
            await self._trip(f"drift_score={drift_score:.3f}>{self._drift_thr}",
                             pause_minutes=30)
            return False
        return True

    async def check_latency(self, latency_ms: float) -> float:
        """
        Verifica latência da exchange.
        Retorna multiplicador de confiança (0.5 se degradado, 1.0 se OK).
        """
        if latency_ms > self._latency_thr * 2:
            # Latência crítica → trip
            await self._trip(f"latency={latency_ms:.0f}ms >> {self._latency_thr*2:.0f}ms",
                             pause_minutes=5)
            return 0.0
        elif latency_ms > self._latency_thr:
            # Latência alta → reduz confiança
            mult = max(0.3, 1.0 - (latency_ms - self._latency_thr) / self._latency_thr)
            async with self._lock:
                self._confidence_mult = round(mult, 2)
            log.warning("cb_latency_degraded",
                        latency_ms=latency_ms, confidence_mult=mult)
            return mult
        else:
            async with self._lock:
                self._confidence_mult = 1.0
            return 1.0

    async def check_freshness(self, data_age_seconds: float) -> bool:
        """Verifica frescor dos dados."""
        if data_age_seconds > self._freshness_lim:
            await self._trip(f"data_stale={data_age_seconds:.1f}s>{self._freshness_lim}s",
                             pause_minutes=0)  # Trip imediato, dura até dados frescos
            return False
        return True

    async def record_trade_result(self, won: bool) -> bool:
        """Registra resultado de trade. Retorna False se requer aprovação."""
        async with self._lock:
            if won:
                self._consecutive_losses = max(0, self._consecutive_losses - 1)
            else:
                self._consecutive_losses += 1

            if self._consecutive_losses >= self._loss_limit:
                self._requires_approval = True
                self._trip_count += 1
                self._last_trip_reason = f"consecutive_losses={self._consecutive_losses}"
                log.critical("cb_consecutive_losses",
                             count=self._consecutive_losses,
                             action="requires_manual_approval")
                return False
        return True

    async def record_error(self) -> None:
        """Registra erro de processamento."""
        now = time.time()
        self._error_window.append(now)
        # Manter apenas últimos 5min
        self._error_window = [t for t in self._error_window if now - t < 300]
        self._request_count += 1

        recent_requests = max(self._request_count, 1)
        error_rate = len(self._error_window) / recent_requests

        if error_rate > self._error_rate_lim and len(self._error_window) > 10:
            await self._trip(f"error_rate={error_rate:.1%}>{self._error_rate_lim:.1%}",
                             pause_minutes=15)

    # ── Estado ───────────────────────────────────────────────────────

    def is_open(self) -> bool:
        """Retorna True se OPEN (sinais bloqueados)."""
        if self._state == CBState.OPEN:
            # Verificar se é hora de tentar reabrir
            if self._reopen_at and time.time() >= self._reopen_at:
                self._state = CBState.HALF_OPEN
                log.info("cb_half_open", reason="timeout_expired")
                return False
            return True
        return False

    def is_closed(self) -> bool:
        return self._state == CBState.CLOSED

    def allows_signal(self) -> bool:
        """Verifica se pode publicar sinal."""
        if self._requires_approval:
            return False
        return not self.is_open()

    def get_confidence_multiplier(self) -> float:
        return self._confidence_mult if not self.is_open() else 0.0

    async def reset(self, manual: bool = False) -> None:
        """Reseta o circuit breaker (manual ou automático)."""
        async with self._lock:
            prev = self._state
            self._state              = CBState.CLOSED
            self._reason             = ""
            self._opened_at          = None
            self._reopen_at          = None
            self._confidence_mult    = 1.0
            if manual:
                self._requires_approval  = False
                self._consecutive_losses = 0

        for fn in self._on_reset:
            try: fn({"prev_state": prev.value, "manual": manual})
            except Exception: pass

        log.info("cb_reset", manual=manual)

    async def _trip(self, reason: str, pause_minutes: float = 30) -> None:
        """Dispara o circuit breaker."""
        async with self._lock:
            if self._state == CBState.OPEN:
                return  # Já aberto
            self._state     = CBState.OPEN
            self._reason    = reason
            self._opened_at = time.time()
            self._reopen_at = (time.time() + pause_minutes * 60
                               if pause_minutes > 0 else None)
            self._trip_count += 1
            self._last_trip_reason = reason

        for fn in self._on_trip:
            try: fn({"reason": reason, "pause_min": pause_minutes})
            except Exception: pass

        log.warning("circuit_breaker_tripped",
                    reason=reason, pause_min=pause_minutes, trip_count=self._trip_count)

    def on_trip(self, fn: Callable) -> None:
        self._on_trip.append(fn)

    def on_reset(self, fn: Callable) -> None:
        self._on_reset.append(fn)

    def approve_signals(self) -> None:
        """Aprovação manual para retomar sinais após perdas consecutivas."""
        self._requires_approval  = False
        self._consecutive_losses = 0
        log.info("cb_manual_approval", action="signals_resumed")

    def get_status(self) -> CBStatus:
        return CBStatus(
            state=self._state.value,
            reason=self._reason,
            opened_at=self._opened_at,
            reopen_at=self._reopen_at,
            consecutive_losses=self._consecutive_losses,
            confidence_multiplier=self._confidence_mult,
            requires_approval=self._requires_approval,
            trip_count=self._trip_count,
            last_trip_reason=self._last_trip_reason,
        )
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/liquidity_scorer.py — NOVO: score de liquidez + slippage
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/liquidity_scorer.py"] = '''\
"""
NEXUS 2.0 — Liquidity Scorer
Estima qualidade de execução, slippage e liquidez disponível.
Sem acesso a order book L2 real — usa proxies OHLCV.
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from dataclasses import dataclass
from typing import Optional
import time


@dataclass
class LiquidityResult:
    score: float                 # 0.0 (péssima) — 1.0 (excelente)
    slippage_estimate_pct: float # Estimativa de slippage (%)
    spread_proxy_pct: float      # Spread implícito estimado
    depth_score: float           # 0-1 profundidade estimada
    execution_quality: str       # "excellent"|"good"|"fair"|"poor"
    expected_hold_time_min: int  # Duração esperada da posição
    order_size_limit_usd: float  # Tamanho máximo sem impacto significativo
    details: dict


class LiquidityScorer:
    """
    Estima liquidez e qualidade de execução via proxies de OHLCV.

    Proxies usados:
      - Bid-ask spread proxy: (High - Low) / Close × fator_timeframe
      - Volume depth:  Volume atual vs média histórica
      - Volume profile: distribuição intrasessão
      - Price impact: variação vs volume (Kyle's lambda proxy)
      - Amihud illiquidity: |return| / volume
    """

    # Fatores de ajuste por timeframe (normaliza o range para spread estimado)
    TF_SPREAD_FACTOR = {
        "1m": 0.10, "3m": 0.12, "5m": 0.15, "15m": 0.20,
        "30m": 0.25, "1h": 0.30, "4h": 0.35, "1d": 0.40,
    }

    # Limites de tamanho por categoria de ativo (USD)
    ASSET_LIMITS = {
        "BTC": 500_000, "ETH": 200_000, "SOL": 50_000,
        "BNB": 50_000,  "XRP": 20_000,  "default": 10_000,
    }

    def score(self, df: pd.DataFrame, symbol: str,
              timeframe: str = "1h",
              target_size_usd: float = 10_000.0) -> LiquidityResult:
        """Calcula score de liquidez completo."""
        if df is None or len(df) < 20:
            return LiquidityResult(
                score=0.5, slippage_estimate_pct=0.1, spread_proxy_pct=0.05,
                depth_score=0.5, execution_quality="unknown",
                expected_hold_time_min=60, order_size_limit_usd=10_000,
                details={}
            )

        recent = df.tail(50)
        last   = recent.iloc[-1]

        # 1. Spread proxy (Corwin-Schultz estimator simplificado)
        hl_ratio  = (recent["high"] - recent["low"]) / recent["close"]
        tf_factor = self.TF_SPREAD_FACTOR.get(timeframe, 0.30)
        spread_pct = float(hl_ratio.mean() * tf_factor)

        # 2. Volume depth score
        vol_ma    = float(recent["volume"].mean())
        vol_std   = float(recent["volume"].std())
        vol_now   = float(last["volume"])
        depth_score = min(1.0, vol_now / (vol_ma + 1e-9) * 0.5 +
                          vol_ma / (vol_std + vol_ma + 1e-9) * 0.5)

        # 3. Amihud illiquidity (|return| / $volume)
        returns   = recent["close"].pct_change().abs()
        dv        = recent["close"] * recent["volume"]  # Dollar volume
        amihud    = float((returns / (dv + 1e-9)).mean())
        # Normalizar: valores baixos = boa liquidez
        amihud_score = float(np.clip(1.0 - amihud * 1e6, 0.0, 1.0))

        # 4. Kyle's Lambda proxy (price impact per unit volume)
        price_chg = recent["close"].diff().abs()
        lambda_ky = float((price_chg / (recent["volume"] + 1e-9)).mean())
        lambda_score = float(np.clip(1.0 - lambda_ky * 100, 0.0, 1.0))

        # 5. Score composto
        liquidity_score = (
            amihud_score * 0.35 +
            depth_score  * 0.30 +
            lambda_score * 0.20 +
            (1.0 - min(spread_pct * 20, 1.0)) * 0.15
        )
        liquidity_score = float(np.clip(liquidity_score, 0.0, 1.0))

        # 6. Estimativa de slippage
        base_symbol = symbol.split("/")[0]
        size_limit  = self.ASSET_LIMITS.get(base_symbol, self.ASSET_LIMITS["default"])
        size_ratio  = target_size_usd / max(size_limit, 1.0)
        slippage_pct = spread_pct * 0.5 + size_ratio * spread_pct * 2.0
        slippage_pct = float(np.clip(slippage_pct, 0.001, 0.05))

        # 7. Hold time estimado baseado em volatilidade + liquidez
        atr_pct = float(df.get("atr_14", pd.Series([last["close"] * 0.01])).iloc[-1])
        if df.columns.str.contains("atr_14").any():
            atr_pct = float(df["atr_14"].iloc[-1]) / float(last["close"])
        hold_time = self._estimate_hold_time(atr_pct, timeframe, liquidity_score)

        # 8. Qualidade de execução
        quality = (
            "excellent" if liquidity_score > 0.80 else
            "good"      if liquidity_score > 0.60 else
            "fair"      if liquidity_score > 0.40 else
            "poor"
        )

        return LiquidityResult(
            score=round(liquidity_score, 4),
            slippage_estimate_pct=round(slippage_pct * 100, 4),
            spread_proxy_pct=round(spread_pct * 100, 4),
            depth_score=round(depth_score, 4),
            execution_quality=quality,
            expected_hold_time_min=hold_time,
            order_size_limit_usd=size_limit,
            details={
                "amihud_score":  round(amihud_score, 4),
                "lambda_score":  round(lambda_score, 4),
                "vol_ratio":     round(vol_now / (vol_ma + 1e-9), 3),
                "hl_spread_pct": round(spread_pct * 100, 4),
            }
        )

    def _estimate_hold_time(self, atr_pct: float, timeframe: str,
                            liquidity: float) -> int:
        """Estima duração esperada em minutos."""
        tf_base = {"1m": 5, "5m": 20, "15m": 45, "30m": 90,
                   "1h": 180, "4h": 720, "1d": 1440}
        base = tf_base.get(timeframe, 180)
        # Alta volatilidade → posição mais curta
        vol_adj  = 1.0 - min(atr_pct * 20, 0.5)
        # Baixa liquidez → sair mais rápido
        liq_adj  = 0.5 + liquidity * 0.5
        return max(5, int(base * vol_adj * liq_adj))
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/funding_tracker.py — NOVO: funding rates + whale detection
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/funding_tracker.py"] = '''\
"""
NEXUS 2.0 — Funding Rate Tracker + Whale Detector
Rastreia custo de carry em perpetuals e detecta atividade de grandes players.
"""
from __future__ import annotations
import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import numpy as np
import aiohttp
import structlog

log = structlog.get_logger(__name__)


@dataclass
class FundingData:
    symbol: str
    rate: float              # Taxa atual (ex: 0.0001 = 0.01% a cada 8h)
    rate_annual: float       # Anualizado (rate × 3 × 365)
    rate_8h: float           # Por período de 8h
    impact_per_day: float    # Custo/bônus por dia (%)
    trend: str               # "rising"|"falling"|"stable"
    pressure: str            # "long_heavy"|"short_heavy"|"neutral"
    next_funding_min: int    # Minutos até próximo funding
    history: List[float] = field(default_factory=list)


@dataclass
class WhaleActivity:
    detected: bool
    confidence: float        # 0-1
    direction: str           # "buy"|"sell"|"neutral"
    delta_accumulated: float # Volume delta acumulado (proxy)
    large_candles_count: int # Candles com volume >3σ nos últimos N períodos
    cvd_divergence: bool     # Cumulative Volume Delta diverge do preço
    absorption_detected: bool
    details: Dict = field(default_factory=dict)


class FundingRateTracker:
    """
    Coleta e analisa funding rates de exchanges perpétuas.
    Sem API key — usa endpoints públicos da Binance Futures.
    """

    FUNDING_URLS = {
        "binance": "https://fapi.binance.com/fapi/v1/premiumIndex?symbol={}USDT",
        "bybit":   "https://api.bybit.com/v5/market/tickers?category=linear&symbol={}USDT",
    }

    def __init__(self, symbols: List[str] = None):
        self._symbols  = symbols or ["BTC", "ETH", "SOL"]
        self._cache:   Dict[str, FundingData] = {}
        self._history: Dict[str, deque]       = {
            s: deque(maxlen=50) for s in self._symbols
        }
        self._last_fetch: float = 0.0
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=10)
            self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session

    async def fetch_all(self) -> Dict[str, FundingData]:
        """Busca funding rates de todos os símbolos."""
        now = time.time()
        if now - self._last_fetch < 60:  # Cache 60s
            return self._cache

        tasks = [self._fetch_symbol(sym) for sym in self._symbols]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for sym, result in zip(self._symbols, results):
            if isinstance(result, FundingData):
                self._cache[sym] = result
                self._history[sym].append(result.rate)

        self._last_fetch = now
        return self._cache

    async def _fetch_symbol(self, base: str) -> Optional[FundingData]:
        """Busca funding rate de um símbolo."""
        try:
            session = await self._get_session()
            url = self.FUNDING_URLS["binance"].format(base)
            async with session.get(url) as resp:
                if resp.status != 200:
                    return self._synthetic_funding(base)
                data = await resp.json()
                rate = float(data.get("lastFundingRate", 0.0))
                # Próximo funding timestamp
                next_ts = int(data.get("nextFundingTime", 0)) / 1000
                next_min = max(0, int((next_ts - time.time()) / 60))

                # Histórico para tendência
                hist = list(self._history[base])
                trend = self._compute_trend(hist + [rate])
                pressure = (
                    "long_heavy"  if rate > 0.001 else
                    "short_heavy" if rate < -0.001 else
                    "neutral"
                )

                return FundingData(
                    symbol=f"{base}/USDT",
                    rate=rate,
                    rate_annual=rate * 3 * 365,
                    rate_8h=rate,
                    impact_per_day=rate * 3 * 100,   # % por dia
                    trend=trend,
                    pressure=pressure,
                    next_funding_min=next_min,
                    history=hist[-10:],
                )
        except Exception as e:
            log.debug("funding_fetch_error", symbol=base, error=str(e)[:50])
            return self._synthetic_funding(base)

    def _compute_trend(self, rates: List[float]) -> str:
        if len(rates) < 3:
            return "stable"
        slope = np.polyfit(range(len(rates)), rates, 1)[0]
        if slope > 0.00005:  return "rising"
        if slope < -0.00005: return "falling"
        return "stable"

    def _synthetic_funding(self, base: str) -> FundingData:
        """Retorna funding sintético quando API indisponível."""
        return FundingData(
            symbol=f"{base}/USDT", rate=0.0001, rate_annual=0.1095,
            rate_8h=0.0001, impact_per_day=0.03, trend="stable",
            pressure="neutral", next_funding_min=240, history=[],
        )

    def get_for_symbol(self, base: str) -> Optional[FundingData]:
        return self._cache.get(base)

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()


class WhaleDetector:
    """
    Detecta atividade de grandes players (whales) via proxies OHLCV.

    Proxies:
    1. Candles com volume > média + 3σ
    2. CVD (Cumulative Volume Delta) divergindo do preço
    3. Absorção: preço não move apesar de volume alto
    4. Delta acumulado em janela curta
    """

    def __init__(self, lookback: int = 30, sigma_threshold: float = 3.0):
        self._lookback = lookback
        self._sigma    = sigma_threshold

    def detect(self, df, symbol: str) -> WhaleActivity:
        """Detecta atividade de whale no DataFrame."""
        import pandas as pd
        if df is None or len(df) < self._lookback:
            return WhaleActivity(
                detected=False, confidence=0.0, direction="neutral",
                delta_accumulated=0.0, large_candles_count=0,
                cvd_divergence=False, absorption_detected=False
            )

        recent = df.tail(self._lookback)
        last   = recent.iloc[-1]

        # 1. Large candles (volume > mean + 3σ)
        vol_mean = recent["volume"].mean()
        vol_std  = recent["volume"].std()
        large_threshold = vol_mean + self._sigma * vol_std
        large_candles = recent[recent["volume"] > large_threshold]
        n_large = len(large_candles)

        # 2. Cumulative Volume Delta proxy
        # Aproximação: candle bullish = +volume, bearish = -volume
        close = recent["close"].values
        open_ = recent["open"].values if "open" in recent.columns else close
        directions = np.sign(close - open_)
        cvd = np.cumsum(directions * recent["volume"].values)

        # CVD diverge do preço?
        price_dir  = np.sign(close[-1] - close[-5]) if len(close) > 5 else 0
        cvd_dir    = np.sign(cvd[-1] - cvd[-5]) if len(cvd) > 5 else 0
        cvd_div    = price_dir != cvd_dir and abs(price_dir) > 0

        # 3. Delta acumulado (últimos 5 candles)
        delta_acc = float(cvd[-1] - cvd[-6]) if len(cvd) > 6 else float(cvd[-1])

        # 4. Absorção: volume spike + pequeno range
        hl_range  = recent["high"] - recent["low"]
        vol_ratio = recent["volume"] / (vol_mean + 1e-9)
        absorption = bool(
            (vol_ratio.tail(3) > 2.0).any() and
            (hl_range.tail(3) / hl_range.mean() < 0.5).any()
        )

        # Score de confiança
        evidence = (
            min(n_large / 5.0, 1.0) * 0.40 +
            float(cvd_div) * 0.30 +
            float(absorption) * 0.20 +
            min(abs(delta_acc) / (vol_mean * 5 + 1e-9), 1.0) * 0.10
        )

        detected = evidence > 0.35

        # Direção
        if delta_acc > 0 and not cvd_div:
            direction = "buy"
        elif delta_acc < 0 and not cvd_div:
            direction = "sell"
        else:
            direction = "neutral"

        return WhaleActivity(
            detected=detected,
            confidence=round(float(np.clip(evidence, 0.0, 1.0)), 4),
            direction=direction,
            delta_accumulated=round(float(delta_acc), 2),
            large_candles_count=n_large,
            cvd_divergence=cvd_div,
            absorption_detected=absorption,
            details={
                "vol_mean": round(vol_mean, 2),
                "vol_std":  round(vol_std, 2),
                "threshold": round(large_threshold, 2),
                "cvd_last": round(float(cvd[-1]), 2),
            }
        )
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/confidence_decay.py — NOVO: decay da confiança com o tempo
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/confidence_decay.py"] = '''\
"""
NEXUS 2.0 — Confidence Decay Engine
A confiança de um sinal decresce com o tempo e com mudanças de regime.

Modelo de decay:
  conf(t) = conf_0 × exp(-λ × Δt) × regime_factor × volatility_factor

Onde:
  λ (decay_rate) = baseado no timeframe + regime
  Δt = minutos desde geração do sinal
  regime_factor = 1.0 se regime não mudou, 0.3 se mudou drasticamente
"""
from __future__ import annotations
import math
import time
from dataclasses import dataclass
from typing import Optional


# Decay rates base por timeframe (% por minuto)
DECAY_RATES = {
    "1m":  0.050,   # Sinal de 1m perde 50% em ~14min
    "3m":  0.025,
    "5m":  0.015,
    "15m": 0.008,
    "30m": 0.004,
    "1h":  0.002,   # Sinal de 1h perde 50% em ~6h
    "4h":  0.0005,
    "1d":  0.0001,
}

# Multiplicadores de decay por regime
REGIME_DECAY_MULT = {
    "panic":          3.0,   # Decay 3× mais rápido em pânico
    "high_volatility": 2.0,
    "volatile_trend":  1.5,
    "trending_bull":   1.0,
    "trending_bear":   1.0,
    "ranging":         0.8,  # Range: sinal dura mais
    "accumulation":    0.7,
    "distribution":    0.7,
    "risk_off":        2.5,
    "systemic_risk":   4.0,
}


@dataclass
class DecayedSignal:
    original_confidence: float
    current_confidence: float
    decay_rate_per_min: float
    age_minutes: float
    half_life_minutes: float
    still_valid: bool          # conf > threshold mínimo
    regime_changed: bool
    validity_remaining_min: float  # Minutos até expirar (conf < 0.3)


class ConfidenceDecayEngine:
    """
    Aplica decay temporal e de regime à confiança do sinal.
    """

    MIN_VALID_CONFIDENCE = 0.30  # Abaixo disso, sinal expirado

    def compute_current_confidence(
        self,
        original_confidence: float,
        signal_timestamp: float,        # Unix timestamp da geração
        timeframe: str,
        original_regime: str,
        current_regime: str,
        current_volatility: float = 0.5,  # 0-1
        now: Optional[float] = None,
    ) -> DecayedSignal:
        """
        Calcula a confiança atual após decay temporal e de regime.
        """
        now     = now or time.time()
        age_min = (now - signal_timestamp) / 60.0

        # Taxa base pelo timeframe
        base_rate = DECAY_RATES.get(timeframe, 0.002)

        # Ajuste por regime
        regime_mult = REGIME_DECAY_MULT.get(current_regime, 1.0)

        # Ajuste por volatilidade atual (alta vol → decay mais rápido)
        vol_mult = 1.0 + current_volatility * 0.5

        # Taxa final
        decay_rate = base_rate * regime_mult * vol_mult

        # Exponential decay: conf(t) = conf_0 × e^(-λt)
        decayed = original_confidence * math.exp(-decay_rate * age_min)

        # Penalidade por mudança de regime
        regime_changed = original_regime != current_regime
        if regime_changed:
            regime_penalty = REGIME_DECAY_MULT.get(current_regime, 1.0) / 2.0
            decayed *= max(0.1, 1.0 - 0.15 * regime_penalty)

        decayed = float(max(0.0, min(1.0, decayed)))

        # Half-life
        half_life = math.log(2) / max(decay_rate, 1e-9)

        # Tempo restante de validade
        if decayed > self.MIN_VALID_CONFIDENCE and decay_rate > 0:
            remaining = (math.log(decayed / self.MIN_VALID_CONFIDENCE)) / decay_rate
        else:
            remaining = 0.0

        return DecayedSignal(
            original_confidence=original_confidence,
            current_confidence=round(decayed, 4),
            decay_rate_per_min=round(decay_rate, 6),
            age_minutes=round(age_min, 2),
            half_life_minutes=round(half_life, 1),
            still_valid=decayed >= self.MIN_VALID_CONFIDENCE,
            regime_changed=regime_changed,
            validity_remaining_min=round(max(0.0, remaining), 1),
        )
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/nova_bridge.py — NOVO: comunicação Go ↔ Python
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/nova_bridge.py"] = '''\
"""
NEXUS 2.0 — NOVA Bridge
Conecta o NEXUS (Python) ao NOVA Agent (Go) via múltiplos protocolos.

Protocolo Principal: Redis Streams (async, persistente)
Protocolo Sync/RPC: HTTP REST → gRPC (fallback progressivo)
Protocolo Fast:     ZeroMQ PUB (ultra-baixa latência, fire-and-forget)

Arquitetura:
  NEXUS ──Redis Streams──▶ NOVA  (sinais assíncronos, persistidos)
  NEXUS ──ZeroMQ PUB──────▶ NOVA  (alertas em tempo real, <1ms)
  NOVA  ──HTTP/gRPC───────▶ NEXUS (queries síncronas, comandos)

Streams Redis:
  nexus:signals      → sinais TimeSeal 2.0
  nexus:regime       → mudanças de regime
  nexus:health       → heartbeat e métricas
  nexus:alerts       → alertas críticos (circuit breaker, drift)
  nova:commands      → comandos do NOVA → NEXUS (lidos pelo NEXUS)

ZeroMQ:
  tcp://0.0.0.0:5557  → PUB socket (NEXUS publica)
  Tópicos: "signal.", "alert.", "regime."
"""
from __future__ import annotations
import asyncio
import json
import time
from typing import Any, Dict, Optional
import structlog

log = structlog.get_logger(__name__)


class NOVABridge:
    """
    Bridge bidirecional entre NEXUS (Python) e NOVA (Go).
    Multi-protocolo com fallback automático.
    """

    def __init__(self, redis=None, zmq_port: int = 5557,
                 nova_http_url: str = "http://localhost:8090"):
        self._redis   = redis
        self._zmq_port = zmq_port
        self._nova_url = nova_http_url
        self._zmq_socket = None
        self._zmq_ctx    = None
        self._stats = {
            "redis_published": 0,
            "zmq_published":   0,
            "http_published":  0,
            "errors":          0,
        }
        self._command_handlers: Dict[str, Any] = {}

    async def start(self) -> None:
        """Inicia todos os transportes disponíveis."""
        # ZeroMQ
        await self._init_zmq()
        # Listener de comandos do NOVA
        asyncio.create_task(self._command_listener())
        log.info("nova_bridge_started", zmq_port=self._zmq_port)

    async def _init_zmq(self) -> None:
        """Inicializa ZeroMQ PUB socket."""
        try:
            import zmq
            import zmq.asyncio as azmq
            ctx  = azmq.Context()
            sock = ctx.socket(zmq.PUB)
            sock.bind(f"tcp://0.0.0.0:{self._zmq_port}")
            self._zmq_ctx    = ctx
            self._zmq_socket = sock
            log.info("zmq_pub_ready", port=self._zmq_port)
        except ImportError:
            log.warning("zmq_not_available", hint="pip install pyzmq")
        except Exception as e:
            log.error("zmq_init_error", error=str(e))

    # ── Publicação de Sinais ──────────────────────────────────────────

    async def publish_signal(self, signal: Dict) -> bool:
        """
        Publica sinal TimeSeal 2.0 em todos os transportes disponíveis.
        Redis = persistente | ZeroMQ = ultra-rápido | HTTP = fallback
        """
        success = False

        # 1. Redis Streams (principal — persistente, consumer groups)
        if self._redis:
            try:
                payload = self._flatten_for_redis(signal)
                await self._redis.xadd("nexus:signals", payload, maxlen=2000)
                self._stats["redis_published"] += 1
                success = True
            except Exception as e:
                self._stats["errors"] += 1
                log.warning("redis_publish_error", error=str(e)[:60])

        # 2. ZeroMQ (fire-and-forget, sub-ms)
        if self._zmq_socket:
            try:
                topic = f"signal.{signal.get('symbol','').replace('/','')}".encode()
                payload = json.dumps(signal, default=str).encode()
                await self._zmq_socket.send_multipart([topic, payload])
                self._stats["zmq_published"] += 1
                success = True
            except Exception as e:
                log.debug("zmq_publish_error", error=str(e)[:50])

        return success

    async def publish_alert(self, alert_type: str, data: Dict) -> None:
        """Publica alerta crítico (circuit breaker, drift, etc.)."""
        alert = {
            "type": alert_type,
            "timestamp": time.time(),
            "data": data,
        }

        # Redis stream de alertas
        if self._redis:
            try:
                await self._redis.xadd("nexus:alerts", {
                    "type": alert_type,
                    "data": json.dumps(data, default=str)[:2000],
                    "timestamp": str(time.time()),
                }, maxlen=500)
            except Exception:
                pass

        # ZeroMQ (prioritário para alertas)
        if self._zmq_socket:
            try:
                topic = f"alert.{alert_type}".encode()
                payload = json.dumps(alert, default=str).encode()
                await self._zmq_socket.send_multipart([topic, payload])
            except Exception:
                pass

    async def publish_health(self, health_data: Dict) -> None:
        """Publica heartbeat de saúde."""
        if self._redis:
            try:
                await self._redis.xadd("nexus:health", {
                    "data": json.dumps(health_data, default=str)[:3000],
                    "timestamp": str(time.time()),
                }, maxlen=200)
                # Também como key simples para NOVA ler rapidamente
                await self._redis.set("nexus:health:latest",
                                       json.dumps(health_data, default=str),
                                       ex=120)
            except Exception as e:
                log.debug("health_publish_error", error=str(e)[:50])

    async def publish_regime(self, regime_data: Dict) -> None:
        """Publica mudança de regime."""
        if self._redis:
            try:
                await self._redis.xadd("nexus:regime", {
                    "symbol":     regime_data.get("symbol", ""),
                    "regime":     regime_data.get("regime", ""),
                    "confidence": str(regime_data.get("confidence", 0)),
                    "vix_proxy":  str(regime_data.get("vix_proxy", 0)),
                    "warning":    regime_data.get("warning", ""),
                    "timestamp":  str(time.time()),
                }, maxlen=500)
            except Exception:
                pass

        # ZeroMQ
        if self._zmq_socket:
            try:
                topic = b"regime.change"
                payload = json.dumps(regime_data, default=str).encode()
                await self._zmq_socket.send_multipart([topic, payload])
            except Exception:
                pass

    # ── Listener de Comandos do NOVA ──────────────────────────────────

    async def _command_listener(self) -> None:
        """Escuta comandos enviados pelo NOVA Go via Redis Stream."""
        if not self._redis:
            return

        last_id = "$"
        while True:
            try:
                # Lê novos comandos do NOVA
                msgs = await self._redis.xread(
                    {"nova:commands": last_id}, count=10, block=1000
                )
                for stream, messages in (msgs or []):
                    for msg_id, data in messages:
                        last_id = msg_id
                        await self._handle_command(data)
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.debug("command_listener_error", error=str(e)[:60])
                await asyncio.sleep(5)

    async def _handle_command(self, data: Dict) -> None:
        """Processa um comando recebido do NOVA."""
        cmd = data.get(b"command", b"").decode() if isinstance(
            list(data.keys())[0], bytes) else data.get("command", "")

        log.info("nova_command_received", command=cmd)

        handlers = {
            "retrain":     self._cmd_retrain,
            "pause":       self._cmd_pause,
            "resume":      self._cmd_resume,
            "status":      self._cmd_status,
            "approve":     self._cmd_approve,
            "add_symbol":  self._cmd_add_symbol,
        }

        handler = handlers.get(cmd)
        if handler:
            try:
                await handler(data)
            except Exception as e:
                log.error("command_handler_error", cmd=cmd, error=str(e))

    async def _cmd_retrain(self, data: Dict) -> None:
        """Dispara retreinamento solicitado pelo NOVA."""
        log.info("nova_cmd_retrain_requested")
        # Notifica o engine via Redis
        if self._redis:
            await self._redis.set("nexus:cmd:retrain", "1", ex=300)

    async def _cmd_pause(self, data: Dict) -> None:
        log.info("nova_cmd_pause")
        if self._redis:
            await self._redis.set("nexus:cmd:paused", "1", ex=3600)

    async def _cmd_resume(self, data: Dict) -> None:
        log.info("nova_cmd_resume")
        if self._redis:
            await self._redis.delete("nexus:cmd:paused")

    async def _cmd_status(self, data: Dict) -> None:
        log.info("nova_cmd_status_requested")
        # A resposta vem via nexus:health stream

    async def _cmd_approve(self, data: Dict) -> None:
        log.info("nova_cmd_approve_signals")
        if self._redis:
            await self._redis.set("nexus:cmd:approved", "1", ex=3600)

    async def _cmd_add_symbol(self, data: Dict) -> None:
        symbol = data.get(b"symbol", b"").decode() if isinstance(
            list(data.keys())[0], bytes) else data.get("symbol", "")
        log.info("nova_cmd_add_symbol", symbol=symbol)
        if self._redis and symbol:
            await self._redis.sadd("nexus:symbols:dynamic", symbol)

    # ── Helpers ───────────────────────────────────────────────────────

    def _flatten_for_redis(self, signal: Dict) -> Dict[str, str]:
        """
        Redis XADD aceita apenas strings.
        Serializa campos complexos como JSON.
        """
        flat = {}
        for k, v in signal.items():
            if isinstance(v, (dict, list)):
                flat[k] = json.dumps(v, default=str)
            else:
                flat[k] = str(v) if v is not None else ""
        return flat

    @property
    def stats(self) -> Dict:
        return dict(self._stats)

    async def close(self) -> None:
        if self._zmq_socket:
            self._zmq_socket.close()
        if self._zmq_ctx:
            self._zmq_ctx.term()
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/timeseal_v2.py — NOVO: TimeSeal 2.0 completo (~40 campos)
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/timeseal_v2.py"] = '''\
"""
NEXUS 2.0 — TimeSeal 2.0 Builder
Monta o sinal completo com ~40 campos estruturados.

Novos campos vs v1.0:
  signal_id, maestro_session_id, liquidity_score, slippage_estimate_pct,
  expected_hold_time_min, confidence_decay_rate, confidence_at_t,
  alternative_signals, backtest_similar_patterns, risk_adjusted_rr,
  macro_event_proximity_min, funding_rate_impact, order_book_imbalance,
  whale_activity_detected, whale_direction, whale_confidence,
  model_drift_score, data_freshness_seconds, circuit_breaker_state,
  multi_tf_agreement, signal_expires_at, execution_quality
"""
from __future__ import annotations
import json
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

from .ensemble import EnsemblePrediction
from .microstructure import MicrostructureResult
from .regime_classifier import RegimeResult
from .pattern_learner import PatternDetection
from .correlation_tracker import CorrelationMatrix
from .liquidity_scorer import LiquidityResult
from .funding_tracker import FundingData, WhaleActivity
from .confidence_decay import DecayedSignal
from .circuit_breaker import CBStatus
from .drift_detector import DriftReport

import pandas as pd
import numpy as np


def build_timeseal_v2(
    # Identificação
    symbol:          str,
    timeframe:       str,
    maestro_session_id: str = "",

    # Core ML
    df:              Optional["pd.DataFrame"]  = None,
    prediction:      Optional[EnsemblePrediction] = None,
    regime:          Optional[RegimeResult]    = None,
    micro:           Optional[MicrostructureResult] = None,
    patterns:        Optional[PatternDetection] = None,
    correlation:     Optional[CorrelationMatrix] = None,

    # Novos componentes v2.0
    liquidity:       Optional[LiquidityResult]  = None,
    funding:         Optional[FundingData]      = None,
    whale:           Optional[WhaleActivity]    = None,
    decay:           Optional[DecayedSignal]    = None,
    cb_status:       Optional[CBStatus]         = None,
    drift:           Optional[DriftReport]      = None,

    # Multi-timeframe
    mtf_signals:     Optional[Dict[str, str]]   = None,
    mtf_confidences: Optional[Dict[str, float]] = None,

    # Misc
    data_quality:    float = 1.0,
    data_freshness_s: float = 0.0,
    macro_event_proximity_min: int = 999,
    alternative_signals: Optional[List[Dict]] = None,
    backtest_pattern_perf: Optional[Dict] = None,
) -> Dict[str, Any]:
    """
    Constrói o TimeSeal 2.0 completo.
    Este é o produto final do NEXUS — consumido por NOVA, Maestro e Executor.
    """
    now = datetime.now(timezone.utc)
    row = df.iloc[-1] if df is not None and len(df) > 0 else None

    # ── Defaults seguros ──────────────────────────────────────────────
    pred = prediction or _default_prediction()
    reg  = regime or _default_regime()
    mic  = micro  or MicrostructureResult()

    # ── Confidence com decay ──────────────────────────────────────────
    conf_now = decay.current_confidence if decay else pred.confidence
    conf_rate = decay.decay_rate_per_min if decay else 0.002
    expires_at = (now + timedelta(minutes=decay.validity_remaining_min)
                  if decay and decay.validity_remaining_min > 0 else None)

    # ── Liquidity ─────────────────────────────────────────────────────
    liq_score      = liquidity.score if liquidity else 0.5
    slippage_pct   = liquidity.slippage_estimate_pct if liquidity else 0.05
    hold_time      = liquidity.expected_hold_time_min if liquidity else 60
    exec_quality   = liquidity.execution_quality if liquidity else "unknown"

    # ── Funding rate ──────────────────────────────────────────────────
    funding_rate   = funding.rate if funding else 0.0
    funding_impact = funding.impact_per_day if funding else 0.0
    funding_pressure = funding.pressure if funding else "neutral"

    # ── Whale ─────────────────────────────────────────────────────────
    whale_det  = whale.detected if whale else False
    whale_dir  = whale.direction if whale else "neutral"
    whale_conf = whale.confidence if whale else 0.0

    # ── Risk-adjusted R:R ─────────────────────────────────────────────
    atr = 0.01
    if row is not None and "atr_14" in df.columns:
        atr = float(df["atr_14"].iloc[-1]) / float(row.get("close", 1)) if row.get("close") else 0.01

    regime_size_mult = reg.size_multiplier if hasattr(reg, "size_multiplier") else 1.0
    risk_adj_rr = _compute_risk_adjusted_rr(
        atr=atr,
        liquidity_score=liq_score,
        regime_mult=regime_size_mult,
        confidence=pred.confidence,
    )

    # ── Multi-TF agreement ────────────────────────────────────────────
    mtf_agree = _compute_mtf_agreement(
        primary_signal=pred.signal,
        mtf_signals=mtf_signals or {},
    )

    # ── Order book imbalance proxy ────────────────────────────────────
    ob_imbalance = 0.50  # neutro por padrão
    if row is not None:
        oi_proxy = row.get("order_imbalance_proxy", 0.0) if hasattr(row, "get") else 0.0
        ob_imbalance = float(np.clip((float(oi_proxy) + 1.0) / 2.0, 0.0, 1.0))

    # ── Energy score ──────────────────────────────────────────────────
    vol_pres  = float(row.get("volume_ratio", 1.0)) / 3.0 if row is not None else 0.33
    energy    = (
        min(vol_pres, 1.0)  * 0.35 +
        mic.expansion       * 0.35 +
        abs(float(row.get("momentum_score", 0.0)) if row is not None else 0.0) * 0.30
    )
    energy_interp = (
        "explosivo" if energy > 0.75 else
        "elevado"   if energy > 0.55 else
        "moderado"  if energy > 0.35 else
        "baixo"
    )

    # ── Candle context ────────────────────────────────────────────────
    candle_ctx = _build_candle_context(df, row, reg, mic)

    # ── Risk metrics ──────────────────────────────────────────────────
    risk_metrics = {}
    if row is not None:
        risk_metrics = {
            "atr_14":           round(float(row.get("atr_14", 0)), 6),
            "atr_ratio":        round(float(row.get("atr_ratio", 1)), 4),
            "volatility_20":    round(float(row.get("volatility_20", 0)), 6),
            "expected_range":   round(float(row.get("atr_14", 0)) * 2, 6),
            "bb_width":         round(float(row.get("bb_width", 0)), 4),
            "volume_ratio":     round(float(row.get("volume_ratio", 1)), 3),
            "risk_adjusted_rr": round(risk_adj_rr, 3),
        }

    # ── Circuit Breaker state ─────────────────────────────────────────
    cb_state = cb_status.state if cb_status else "closed"
    cb_conf_mult = cb_status.confidence_multiplier if cb_status else 1.0

    # Aplicar multiplicador do circuit breaker à confiança
    conf_final = round(conf_now * cb_conf_mult, 4)

    # ── Drift ─────────────────────────────────────────────────────────
    drift_score = drift.overall_score if drift else 0.0

    # ── Sinal alternativo (outros timeframes/ativos correlatos) ───────
    alt_signals = alternative_signals or []

    # ── Montar TimeSeal 2.0 ───────────────────────────────────────────
    signal_id = str(uuid.uuid4())

    timeseal = {
        # ── IDENTIFICAÇÃO ──────────────────────────────────────────
        "signal_id":           signal_id,
        "maestro_session_id":  maestro_session_id,
        "timestamp":           now.isoformat(),
        "timestamp_unix":      now.timestamp(),
        "symbol":              symbol,
        "timeframe":           timeframe,

        # ── QUALIDADE DOS DADOS ────────────────────────────────────
        "data_quality":        round(data_quality, 3),
        "data_freshness_s":    round(data_freshness_s, 1),

        # ── REGIME ────────────────────────────────────────────────
        "regime":              reg.regime,
        "regime_confidence":   reg.confidence if hasattr(reg, "confidence") else 0.5,
        "regime_adx":          reg.adx if hasattr(reg, "adx") else 20.0,
        "regime_vix_proxy":    reg.vix_proxy if hasattr(reg, "vix_proxy") else 15.0,
        "regime_warning":      reg.warning if hasattr(reg, "warning") else "",

        # ── SINAL ML ──────────────────────────────────────────────
        "signal":              pred.signal,
        "confidence":          conf_final,
        "confidence_original": round(pred.confidence, 4),
        "confidence_decay_rate": round(conf_rate, 6),     # ← NOVO
        "signal_expires_at":   expires_at.isoformat() if expires_at else None,  # ← NOVO
        "model_agreement":     pred.model_agreement,
        "signal_source":       pred.source,
        "probabilities":       {
            "BUY":  pred.probabilities.get("BUY",  0.33),
            "HOLD": pred.probabilities.get("HOLD", 0.34),
            "SELL": pred.probabilities.get("SELL", 0.33),
        },
        "model_divergences":   pred.divergences,
        "model_votes":         pred.model_votes,

        # ── MULTI-TIMEFRAME ────────────────────────────────────────
        "multi_tf_signals":    mtf_signals or {},         # ← NOVO
        "multi_tf_confidences": mtf_confidences or {},   # ← NOVO
        "multi_tf_agreement":  round(mtf_agree, 3),      # ← NOVO

        # ── ENERGY SCORE ──────────────────────────────────────────
        "market_energy_score": {
            "value": round(energy, 4), "interpretation": energy_interp,
            "components": {
                "volume_pressure":    round(min(vol_pres, 1.0), 3),
                "range_expansion":    round(mic.expansion, 3),
                "momentum_alignment": round(abs(float(row.get("momentum_score", 0))
                                              if row is not None else 0), 3),
            }
        },

        # ── MICROESTRUTURA ────────────────────────────────────────
        "microstructure": {
            "velocity": mic.velocity, "expansion": mic.expansion,
            "continuity": mic.continuity, "efficiency": mic.efficiency,
            "absorption": mic.absorption, "micro_slope": mic.micro_slope,
            "probable_breakout": mic.probable_breakout,
            "probable_spike":    mic.probable_spike,
            "probable_fake":     mic.probable_fake,
            "interpretation":    mic.interpretation,
            "energy_score":      mic.energy_score,
        },

        # ── LIQUIDEZ ──────────────────────────────────────────────  ← NOVO
        "liquidity_score":         round(liq_score, 4),
        "slippage_estimate_pct":   round(slippage_pct, 4),
        "expected_hold_time_min":  hold_time,
        "execution_quality":       exec_quality,
        "order_book_imbalance":    round(ob_imbalance, 4),

        # ── FUNDING RATE ──────────────────────────────────────────  ← NOVO
        "funding_rate":            round(funding_rate, 6),
        "funding_rate_impact_pct": round(funding_impact, 4),
        "funding_pressure":        funding_pressure,

        # ── WHALE ACTIVITY ────────────────────────────────────────  ← NOVO
        "whale_activity_detected": whale_det,
        "whale_direction":         whale_dir,
        "whale_confidence":        round(whale_conf, 4),

        # ── RISK ──────────────────────────────────────────────────
        "risk_metrics":            risk_metrics,
        "risk_adjusted_rr":        round(risk_adj_rr, 3),   # ← NOVO

        # ── MACRO ─────────────────────────────────────────────────  ← NOVO
        "macro_event_proximity_min": macro_event_proximity_min,

        # ── CORRELAÇÃO ────────────────────────────────────────────
        "correlation_matrix": {
            "global_avg":  correlation.global_avg if correlation else 0.0,
            "risk_level":  correlation.risk_level if correlation else "normal",
            "safe_haven_pressure": correlation.safe_haven_pressure if correlation else 0.0,
            "intra":       correlation.intra if correlation else {},
        },

        # ── SAFE HAVEN ────────────────────────────────────────────
        "safe_haven_context": {
            "regime_is_risk_off": reg.regime in ("risk_off","panic","systemic_risk") if hasattr(reg, "regime") else False,
            "safe_haven_active":  getattr(reg, "safe_haven_active", False),
            "btc_xau_decoupled":  getattr(reg, "btc_xau_decoupled", False),
            "dxy_trend":          getattr(reg, "dxy_trend", "unknown"),
        },

        # ── PADRÕES ───────────────────────────────────────────────
        "patterns": {
            "list":      patterns.patterns if patterns else [],
            "session":   patterns.session if patterns else "off_hours",
            "pullback":  patterns.pullback_detected if patterns else False,
            "pullback_type": patterns.pullback_type if patterns else "",
            "pullback_conf": patterns.pullback_confidence if patterns else 0.0,
        },

        # ── CANDLE CONTEXT ────────────────────────────────────────
        "candle_context": candle_ctx,

        # ── SINAIS ALTERNATIVOS ───────────────────────────────────  ← NOVO
        "alternative_signals": alt_signals,

        # ── BACKTEST PADRÕES ──────────────────────────────────────  ← NOVO
        "backtest_similar_patterns": backtest_pattern_perf or {},

        # ── CIRCUIT BREAKER ───────────────────────────────────────  ← NOVO
        "circuit_breaker_state": cb_state,
        "circuit_breaker_conf_mult": round(cb_conf_mult, 2),

        # ── DRIFT ─────────────────────────────────────────────────  ← NOVO
        "model_drift_score": round(drift_score, 4),
    }

    return timeseal


# ── Helpers ────────────────────────────────────────────────────────────────

def _compute_risk_adjusted_rr(atr: float, liquidity_score: float,
                               regime_mult: float, confidence: float) -> float:
    """Estima R:R ajustado ao regime e liquidez."""
    base_rr = 2.0  # R:R base
    liq_adj = 0.5 + liquidity_score * 0.5   # 0.5-1.0
    conf_adj = 0.5 + confidence * 0.5        # 0.5-1.0
    return base_rr * regime_mult * liq_adj * conf_adj


def _compute_mtf_agreement(primary_signal: str,
                             mtf_signals: Dict[str, str]) -> float:
    """Calcula acordo entre timeframes."""
    if not mtf_signals:
        return 0.5
    total = len(mtf_signals)
    agree = sum(1 for s in mtf_signals.values() if s == primary_signal)
    return agree / max(total, 1)


def _build_candle_context(df, row, regime, micro) -> str:
    """Constrói contexto de candles legível por IA."""
    if df is None or row is None:
        return "Sem dados de candle disponíveis."
    lines = []
    try:
        close = float(row.get("close", 0)) if hasattr(row, "get") else 0
        lines.append(f"Preço atual: {close:.4f}")
        if hasattr(regime, "regime"):
            lines.append(f"Regime: {regime.regime} (conf: {regime.confidence:.0%})")
        if hasattr(micro, "interpretation"):
            lines.append(f"Microestrutura: {micro.interpretation} (energia: {micro.energy_score:.2f})")
        for feat in ["rsi_14", "macd_hist", "adx_14", "volume_ratio", "atr_ratio"]:
            val = row.get(feat) if hasattr(row, "get") else None
            if val is not None and str(val) not in ("nan", "inf", "-inf"):
                lines.append(f"  {feat}: {float(val):.4f}")
    except Exception as e:
        lines.append(f"[context error: {str(e)[:40]}]")
    return "\n".join(lines)


def _default_prediction():
    from .ensemble import EnsemblePrediction
    return EnsemblePrediction()


def _default_regime():
    from .regime_classifier import RegimeResult
    return RegimeResult()
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/health_v2.py — NOVO: Health Check avançado
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/health_v2.py"] = '''\
"""
NEXUS 2.0 — Advanced Health Check
Métricas detalhadas de saúde do pipeline.
"""
from __future__ import annotations
import asyncio
import time
import psutil
from typing import Dict, Any, Optional
import structlog

log = structlog.get_logger(__name__)


class HealthMonitorV2:
    """
    Monitor de saúde avançado com todas as métricas do pipeline.
    """

    def __init__(self, nexus_engine=None):
        self._engine = nexus_engine
        self._exchange_latency_ms: float = 0.0
        self._prediction_queue: int = 0
        self._last_data_time: float = time.time()
        self._startup_time: float = time.time()
        self._total_signals: int = 0

    def update_exchange_latency(self, ms: float) -> None:
        """Atualiza latência medida da exchange."""
        self._exchange_latency_ms = ms

    def update_data_received(self) -> None:
        """Marca que dados frescos foram recebidos."""
        self._last_data_time = time.time()

    def increment_signals(self) -> None:
        self._total_signals += 1

    async def get_report(self, drift_detector=None, circuit_breaker=None) -> Dict[str, Any]:
        """Gera relatório completo de saúde."""
        now = time.time()

        # Frescor dos dados
        data_freshness = round(now - self._last_data_time, 1)

        # Drift score
        drift_score = 0.0
        if drift_detector and drift_detector.initialized:
            report = drift_detector.check()
            if report:
                drift_score = report.overall_score

        # Circuit breaker
        cb_state = "closed"
        if circuit_breaker:
            cb_state = circuit_breaker.get_status().state

        # Redis
        redis_status = await self._check_redis()

        # Recursos do sistema
        try:
            mem = psutil.virtual_memory()
            cpu = psutil.cpu_percent(interval=0.1)
            mem_pct = mem.percent
        except Exception:
            mem_pct = 0.0
            cpu = 0.0

        # GPU (se disponível)
        gpu_mem_pct = self._check_gpu()

        # Feature quality (simplificado — do drift detector)
        feature_quality = {}
        if drift_detector and drift_detector._last_report:
            top_drifted = drift_detector._last_report.drifted_features[:5]
            for f in top_drifted:
                psi = drift_detector._last_report.psi_scores.get(f, 0)
                feature_quality[f] = {
                    "psi": psi,
                    "quality": "poor" if psi > 0.25 else "degraded" if psi > 0.10 else "ok"
                }

        uptime_s = round(now - self._startup_time, 0)

        return {
            # Status geral
            "status":       self._overall_status(data_freshness, drift_score, cb_state),
            "uptime_s":     uptime_s,
            "total_signals": self._total_signals,

            # Dados
            "data_freshness_seconds": data_freshness,

            # Modelo
            "model_drift_score":    round(drift_score, 4),
            "feature_quality":      feature_quality,

            # Exchange
            "exchange_latency_ms":  round(self._exchange_latency_ms, 1),

            # Infraestrutura
            "redis_connection_status": redis_status,
            "circuit_breaker_state":   cb_state,
            "prediction_queue_size":   self._prediction_queue,

            # Recursos
            "cpu_usage_pct":    round(cpu, 1),
            "memory_usage_pct": round(mem_pct, 1),
            "gpu_memory_pct":   gpu_mem_pct,

            # Timestamp
            "timestamp": time.time(),
        }

    def _overall_status(self, freshness: float, drift: float, cb: str) -> str:
        if cb == "open":
            return "circuit_open"
        if freshness > 120 or drift > 0.8:
            return "unhealthy"
        if freshness > 60 or drift > 0.4:
            return "degraded"
        return "healthy"

    async def _check_redis(self) -> str:
        try:
            if self._engine and hasattr(self._engine, "redis") and self._engine.redis:
                await self._engine.redis.ping()
                return "healthy"
            return "not_configured"
        except Exception:
            return "unhealthy"

    def _check_gpu(self) -> float:
        try:
            import torch
            if torch.cuda.is_available():
                mem = torch.cuda.memory_allocated() / torch.cuda.max_memory_allocated()
                return round(float(mem) * 100, 1)
        except Exception:
            pass
        try:
            import GPUtil
            gpus = GPUtil.getGPUs()
            if gpus:
                return round(gpus[0].memoryUtil * 100, 1)
        except Exception:
            pass
        return 0.0
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/signal_api_v2.py — FastAPI com novos endpoints
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/signal_api_v2.py"] = '''\
"""
NEXUS 2.0 — Signal API v2
FastAPI com endpoints expandidos:
  GET  /health               → Health check avançado
  GET  /signal/{symbol}      → Último TimeSeal 2.0
  GET  /signals              → Todos os sinais ativos
  GET  /regime               → Regime atual
  GET  /circuit-breaker      → Status do circuit breaker
  POST /circuit-breaker/reset → Reset manual do CB
  POST /circuit-breaker/approve → Aprovação de sinais após perdas
  GET  /drift                → Relatório de drift
  GET  /drift/features       → Features com drift
  GET  /liquidity/{symbol}   → Score de liquidez
  GET  /whale/{symbol}       → Atividade de whale
  POST /trade/result         → Registra resultado de trade
  GET  /metrics              → Métricas Prometheus (se habilitado)
  WS   /ws/signals           → WebSocket stream de sinais
"""
from __future__ import annotations
import asyncio
import json
import time
from typing import Dict, Optional
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import PlainTextResponse
import structlog

log = structlog.get_logger(__name__)


def create_nexus_app_v2(engine=None) -> FastAPI:
    """Cria a aplicação FastAPI v2."""
    app = FastAPI(
        title="NEXUS Signal Engine v2.0",
        description="Motor de sinais de trading com TimeSeal 2.0",
        version="2.0.0",
    )

    _ws_clients = []

    @app.get("/health")
    async def health():
        """Health check avançado com todas as métricas."""
        if engine is None:
            return {"status": "no_engine", "timestamp": time.time()}
        try:
            health_mon = getattr(engine, "health_monitor", None)
            drift_det  = getattr(engine, "drift_detector", None)
            cb         = getattr(engine, "circuit_breaker", None)
            if health_mon:
                return await health_mon.get_report(drift_det, cb)
            return {"status": "healthy", "timestamp": time.time()}
        except Exception as e:
            return {"status": "error", "error": str(e)[:100], "timestamp": time.time()}

    @app.get("/signal/{symbol}")
    async def get_signal(symbol: str, decoded: bool = False):
        """Último sinal TimeSeal 2.0 de um ativo."""
        if engine is None:
            raise HTTPException(503, "Engine not initialized")
        symbol_clean = symbol.replace("-", "/").upper()
        sig = engine.get_latest(symbol_clean)
        if sig is None:
            raise HTTPException(404, f"No signal for {symbol_clean}")
        return sig

    @app.get("/signals")
    async def get_all_signals(min_confidence: float = 0.0):
        """Todos os sinais ativos acima do threshold."""
        if engine is None:
            raise HTTPException(503, "Engine not initialized")
        all_sigs = engine.get_latest()
        if min_confidence > 0:
            all_sigs = {k: v for k, v in all_sigs.items()
                        if v.get("confidence", 0) >= min_confidence}
        return {"count": len(all_sigs), "signals": all_sigs}

    @app.get("/regime")
    async def get_regime():
        """Regime atual de todos os ativos monitorados."""
        if engine is None:
            raise HTTPException(503, "Engine not initialized")
        all_sigs = engine.get_latest()
        return {
            sym: {
                "regime": s.get("regime", "unknown"),
                "confidence": s.get("regime_confidence", 0),
                "warning": s.get("regime_warning", ""),
                "vix_proxy": s.get("regime_vix_proxy", 0),
            }
            for sym, s in all_sigs.items()
        }

    @app.get("/circuit-breaker")
    async def get_circuit_breaker():
        """Status atual do circuit breaker."""
        cb = getattr(engine, "circuit_breaker", None)
        if cb is None:
            return {"state": "not_configured"}
        status = cb.get_status()
        return {
            "state":                status.state,
            "reason":               status.reason,
            "consecutive_losses":   status.consecutive_losses,
            "confidence_mult":      status.confidence_multiplier,
            "requires_approval":    status.requires_approval,
            "trip_count":           status.trip_count,
            "last_trip_reason":     status.last_trip_reason,
            "opened_at":            status.opened_at,
            "reopen_at":            status.reopen_at,
        }

    @app.post("/circuit-breaker/reset")
    async def reset_circuit_breaker(manual: bool = True):
        """Reset manual do circuit breaker."""
        cb = getattr(engine, "circuit_breaker", None)
        if cb is None:
            raise HTTPException(404, "Circuit breaker not configured")
        await cb.reset(manual=manual)
        return {"status": "reset", "manual": manual}

    @app.post("/circuit-breaker/approve")
    async def approve_signals():
        """Aprova retomada de sinais após perdas consecutivas."""
        cb = getattr(engine, "circuit_breaker", None)
        if cb is None:
            raise HTTPException(404, "Circuit breaker not configured")
        cb.approve_signals()
        return {"status": "approved", "timestamp": time.time()}

    @app.get("/drift")
    async def get_drift():
        """Relatório de drift do modelo."""
        dd = getattr(engine, "drift_detector", None)
        if dd is None:
            return {"status": "not_configured"}
        report = dd.check(force=True)
        if report is None:
            return {"status": "insufficient_data", "score": 0.0}
        return {
            "overall_score":      report.overall_score,
            "severity":           report.severity,
            "retrain_recommended": report.retrain_recommended,
            "drifted_features":   report.drifted_features[:10],
            "top_psi_scores":     dict(list(report.psi_scores.items())[:10]),
            "details":            report.details,
        }

    @app.get("/drift/features")
    async def get_drifted_features():
        """Features com drift detectado."""
        dd = getattr(engine, "drift_detector", None)
        if dd is None or not dd.initialized:
            return {"features": []}
        report = dd.check()
        if not report:
            return {"features": []}
        return {
            "drifted": report.drifted_features,
            "psi_scores": report.psi_scores,
            "kl_scores":  report.kl_scores,
            "severity":   report.severity,
        }

    @app.post("/trade/result")
    async def record_trade_result(
        symbol: str, won: bool, r_multiple: float = 1.0,
        pattern_name: str = ""
    ):
        """Registra resultado de trade (para circuit breaker e pattern learner)."""
        cb = getattr(engine, "circuit_breaker", None)
        pl = getattr(engine, "patterns", None)

        results = {}
        if cb:
            ok = await cb.record_trade_result(won)
            results["circuit_breaker"] = "ok" if ok else "requires_approval"
        if pl and pattern_name:
            pl.evaluate_pattern_outcome(pattern_name, won, r_multiple)
            results["pattern_learner"] = "updated"

        return {"status": "recorded", "symbol": symbol, "won": won,
                "r_multiple": r_multiple, "results": results}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def prometheus_metrics():
        """Exporta métricas no formato Prometheus."""
        if engine is None:
            return "# NEXUS Engine not initialized\n"

        stats = getattr(engine, "_stats", {})
        lines = [
            f"# HELP nexus_signals_published Total signals published",
            f"nexus_signals_published {stats.get('signals_published', 0)}",
            f"nexus_errors_total {stats.get('errors', 0)}",
            f"nexus_processed_total {stats.get('processed', 0)}",
        ]

        cb = getattr(engine, "circuit_breaker", None)
        if cb:
            status = cb.get_status()
            lines.append(f'nexus_cb_state{{state="{status.state}"}} 1')
            lines.append(f"nexus_cb_trip_count {status.trip_count}")

        dd = getattr(engine, "drift_detector", None)
        if dd:
            lines.append(f"nexus_drift_score {dd.get_score():.4f}")

        return "\n".join(lines) + "\n"

    @app.websocket("/ws/signals")
    async def websocket_signals(ws: WebSocket):
        """WebSocket stream de sinais em tempo real."""
        await ws.accept()
        _ws_clients.append(ws)
        try:
            while True:
                # Mantém conexão viva
                await asyncio.sleep(1)
                await ws.send_json({"type": "ping", "ts": time.time()})
        except WebSocketDisconnect:
            pass
        finally:
            if ws in _ws_clients:
                _ws_clients.remove(ws)

    # Função para broadcast de sinais via WebSocket (chamada pelo engine)
    app.state.ws_clients = _ws_clients

    async def broadcast_signal(signal: dict):
        dead = []
        for ws in _ws_clients:
            try:
                await ws.send_json(signal)
            except Exception:
                dead.append(ws)
        for ws in dead:
            _ws_clients.remove(ws)

    app.state.broadcast_signal = broadcast_signal

    return app
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/nexus_engine_v2.py — Orquestrador v2 com todos os componentes
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/nexus_engine_v2.py"] = '''\
"""
NEXUS 2.0 — Engine Principal
Orquestra todos os componentes com Circuit Breaker, Drift Detection,
TimeSeal 2.0, Funding Tracker, Whale Detector e NOVA Bridge.
"""
from __future__ import annotations
import asyncio
import json
import time
from typing import Dict, List, Optional

import structlog

# Componentes v1 (mantidos)
from .market_data import MarketDataCollector
from .feature_builder import FeatureBuilder
from .microstructure import MicrostructureDetector
from .regime_classifier import RegimeClassifier
from .ensemble import NEXUSEnsemble
from .pattern_learner import PatternLearner
from .correlation_tracker import CorrelationTracker

# Componentes v2 (novos)
from .circuit_breaker import CircuitBreaker
from .drift_detector import DriftDetector
from .liquidity_scorer import LiquidityScorer
from .funding_tracker import FundingRateTracker, WhaleDetector
from .confidence_decay import ConfidenceDecayEngine
from .health_v2 import HealthMonitorV2
from .nova_bridge import NOVABridge
from .timeseal_v2 import build_timeseal_v2

log = structlog.get_logger(__name__)


class NexusEngine:
    """
    Motor NEXUS 2.0 — Orquestrador assíncrono completo.
    """

    # Configuração de grupos por timeframe
    GROUPS = {
        "fast":    {"symbols": ["BTC/USDT", "ETH/USDT"],
                    "timeframes": ["5m", "15m"], "interval": 60},
        "medium":  {"symbols": ["BTC/USDT","ETH/USDT","SOL/USDT","BNB/USDT"],
                    "timeframes": ["1h", "4h"],  "interval": 300},
        "slow":    {"symbols": ["BTC/USDT","ETH/USDT","SOL/USDT",
                                "BNB/USDT","XRP/USDT","LINK/USDT"],
                    "timeframes": ["4h", "1d"],  "interval": 900},
    }

    def __init__(self, config: dict = None, redis=None, db=None,
                 maestro_session_id: str = ""):
        cfg = config or {}

        self._running = False
        self._tasks: List[asyncio.Task] = []
        self._latest: Dict[str, Dict] = {}
        self._maestro_session_id = maestro_session_id

        self.redis = redis
        self.db    = db

        self._stats = {
            "processed": 0, "signals_published": 0,
            "errors": 0, "retrains": 0,
        }

        # ── Componentes v1 ─────────────────────────────────────────
        primary_ex  = cfg.get("exchange", "binance")
        use_testnet = cfg.get("binance_testnet", True)
        self.data     = MarketDataCollector(primary_ex, binance_testnet=use_testnet)
        self.features = FeatureBuilder()
        self.micro_det= MicrostructureDetector()
        self.regime_cls = RegimeClassifier()
        self.ensemble = NEXUSEnsemble(cfg.get("model_dir", "models/nexus"))
        self.patterns = PatternLearner()
        self.corr     = CorrelationTracker()

        # ── Componentes v2 (novos) ─────────────────────────────────
        self.circuit_breaker  = CircuitBreaker(
            drift_threshold=cfg.get("drift_threshold", 0.40),
            latency_ms_threshold=cfg.get("latency_threshold_ms", 500.0),
            consecutive_loss_limit=cfg.get("max_consecutive_losses", 5),
            pause_minutes=cfg.get("cb_pause_minutes", 30.0),
        )
        self.drift_detector   = DriftDetector()
        self.liquidity_scorer = LiquidityScorer()
        self.funding_tracker  = FundingRateTracker()
        self.whale_detector   = WhaleDetector()
        self.decay_engine     = ConfidenceDecayEngine()
        self.health_monitor   = HealthMonitorV2(self)
        self.nova_bridge      = NOVABridge(
            redis=redis,
            zmq_port=cfg.get("zmq_port", 5557),
            nova_http_url=cfg.get("nova_url", "http://localhost:8090"),
        )

        # Listeners do circuit breaker
        self.circuit_breaker.on_trip(lambda d: asyncio.create_task(
            self.nova_bridge.publish_alert("circuit_breaker_trip", d)
        ))

    # ── Lifecycle ──────────────────────────────────────────────────────

    async def start(self):
        """Inicia o engine completo."""
        self._running = True

        # Inicia bridge com NOVA
        await self.nova_bridge.start()

        # Busca funding rates iniciais
        asyncio.create_task(self._funding_loop())

        # Loops por grupo de ativos
        for group_name, group_cfg in self.GROUPS.items():
            task = asyncio.create_task(
                self._group_loop(
                    group_cfg["symbols"],
                    group_cfg["timeframes"],
                    group_cfg["interval"],
                )
            )
            self._tasks.append(task)

        # Loops de manutenção
        self._tasks.append(asyncio.create_task(self._retrain_loop()))
        self._tasks.append(asyncio.create_task(self._health_loop()))
        self._tasks.append(asyncio.create_task(self._drift_check_loop()))

        log.info("nexus_v2_started", groups=list(self.GROUPS.keys()))

    async def stop(self):
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.data.close_all()
        await self.funding_tracker.close()
        await self.nova_bridge.close()
        log.info("nexus_v2_stopped")

    # ── Processamento ──────────────────────────────────────────────────

    async def _group_loop(self, symbols: List[str],
                           timeframes: List[str], interval: int):
        while self._running:
            t0 = time.time()
            try:
                await self._process_group(symbols, timeframes)
            except asyncio.CancelledError:
                break
            except Exception as e:
                self._stats["errors"] += 1
                log.error("group_loop_error", error=str(e)[:100])
                await self.circuit_breaker.record_error()
            elapsed = time.time() - t0
            await asyncio.sleep(max(1.0, interval - elapsed))

    async def _process_group(self, symbols: List[str], timeframes: List[str]):
        df_map = await self.data.fetch_group(symbols, timeframes, limit=300)
        tasks  = [self._process_symbol(sym, df_map.get(sym, {}), timeframes)
                  for sym in symbols]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _process_symbol(self, symbol: str,
                               df_dict: Dict, timeframes: List[str]):
        """Pipeline completo v2 para um ativo."""
        t_start = time.time()

        # Verificar circuit breaker ANTES de processar
        if self.circuit_breaker.is_open():
            log.debug("cb_skipping_symbol", symbol=symbol)
            return

        # Verificar pausa do NOVA
        if self.redis:
            try:
                paused = await self.redis.exists("nexus:cmd:paused")
                if paused:
                    return
            except Exception:
                pass

        # Escolher timeframe primário
        df_primary = None
        primary_tf = "1h"
        for tf in ["1h", "15m", "4h", "5m"]:
            if tf in df_dict and df_dict[tf] is not None and len(df_dict[tf]) >= 60:
                df_primary = df_dict[tf]
                primary_tf = tf
                break

        if df_primary is None:
            return

        try:
            # 1. Features
            df_feat   = self.features.build(df_primary)
            feat_cols = self.features.get_feature_cols(df_feat)

            # 2. Atualiza correlação
            self.corr.update_price(symbol, df_primary["close"])

            # 3. Mede latência
            lat_start = time.time()
            # (latência já medida no fetch anterior)
            latency_ms = (time.time() - lat_start) * 1000 + self.data._stats.get("last_latency_ms", 50)
            self.health_monitor.update_exchange_latency(latency_ms)

            # 4. Circuit breaker: latência
            conf_mult = await self.circuit_breaker.check_latency(latency_ms)

            # 5. Frescor dos dados
            freshness = time.time() - df_primary.index[-1].timestamp()
            self.health_monitor.update_data_received()
            await self.circuit_breaker.check_freshness(freshness)

            # 6. Ensemble
            prediction = self.ensemble.predict(df_feat, feat_cols)

            # 7. Regime
            regime = self.regime_cls.classify(df_feat)

            # 8. Microestrutura
            micro  = self.micro_det.analyze(df_feat)

            # 9. Padrões
            patt   = self.patterns.detect(df_feat, symbol, primary_tf)

            # 10. Correlação
            corr_matrix = self.corr.compute_matrix()

            # 11. Qualidade dos dados
            quality = self.data.data_quality(df_primary)

            # 12. NOVO: Liquidez
            liquidity = self.liquidity_scorer.score(df_feat, symbol, primary_tf)

            # 13. NOVO: Funding Rate
            base = symbol.split("/")[0]
            funding_data = self.funding_tracker.get_for_symbol(base)

            # 14. NOVO: Whale Detection
            whale = self.whale_detector.detect(df_feat, symbol)

            # 15. NOVO: Multi-timeframe
            mtf_signals     = {}
            mtf_confidences = {}
            for tf, df_tf in df_dict.items():
                if tf != primary_tf and df_tf is not None and len(df_tf) >= 60:
                    df_tf_feat = self.features.build(df_tf)
                    pred_tf    = self.ensemble.predict(df_tf_feat, feat_cols)
                    mtf_signals[tf]     = pred_tf.signal
                    mtf_confidences[tf] = pred_tf.confidence

            # 16. NOVO: Drift detection
            last_row = df_feat.iloc[-1]
            self.drift_detector.push_row(last_row.to_dict())
            await self.circuit_breaker.check_drift(self.drift_detector.get_score())

            # 17. NOVO: Confidence Decay
            signal_ts = time.time()
            decay = self.decay_engine.compute_current_confidence(
                original_confidence=prediction.confidence,
                signal_timestamp=signal_ts,
                timeframe=primary_tf,
                original_regime=regime.regime,
                current_regime=regime.regime,
                current_volatility=float(last_row.get("volatility_20", 0.5)),
            )

            # 18. NOVO: Circuit Breaker status
            cb_status = self.circuit_breaker.get_status()

            # 19. NOVO: Drift report
            drift_report = self.drift_detector.check()

            # 20. Backtest de padrões similares
            backtest = self.patterns.get_pattern_performance()

            # 21. Monta TimeSeal 2.0
            signal = build_timeseal_v2(
                symbol=symbol,
                timeframe=primary_tf,
                maestro_session_id=self._maestro_session_id,
                df=df_feat,
                prediction=prediction,
                regime=regime,
                micro=micro,
                patterns=patt,
                correlation=corr_matrix,
                liquidity=liquidity,
                funding=funding_data,
                whale=whale,
                decay=decay,
                cb_status=cb_status,
                drift=drift_report,
                mtf_signals=mtf_signals,
                mtf_confidences=mtf_confidences,
                data_quality=quality,
                data_freshness_s=freshness,
                backtest_pattern_perf=backtest,
            )

            # 22. Cache
            self._latest[symbol] = signal
            self._stats["processed"] += 1
            self.health_monitor.increment_signals()

            # 23. Publica (se circuit breaker fechado)
            if self.circuit_breaker.allows_signal():
                await self.nova_bridge.publish_signal(signal)
                await self.nova_bridge.publish_regime({
                    "symbol": symbol, "regime": regime.regime,
                    "confidence": regime.confidence, "vix_proxy": regime.vix_proxy,
                    "warning": regime.warning,
                })
                self._stats["signals_published"] += 1

            elapsed_ms = (time.time() - t_start) * 1000
            log.info("nexus_v2_signal",
                     symbol=symbol, signal=prediction.signal,
                     conf=f"{signal['confidence']:.0%}",
                     regime=regime.regime, decay=f"{decay.validity_remaining_min:.0f}min",
                     cb=cb_status.state, drift=f"{self.drift_detector.get_score():.3f}",
                     ms=f"{elapsed_ms:.0f}")

        except Exception as e:
            self._stats["errors"] += 1
            await self.circuit_breaker.record_error()
            log.error("symbol_process_v2_error", symbol=symbol, error=str(e)[:100])

    # ── Loops de manutenção ────────────────────────────────────────────

    async def _funding_loop(self):
        """Atualiza funding rates a cada 15min."""
        while self._running:
            try:
                await self.funding_tracker.fetch_all()
            except Exception as e:
                log.error("funding_loop_error", error=str(e)[:60])
            await asyncio.sleep(900)

    async def _health_loop(self):
        """Publica health report a cada 30s."""
        while self._running:
            try:
                report = await self.health_monitor.get_report(
                    self.drift_detector, self.circuit_breaker
                )
                await self.nova_bridge.publish_health(report)
            except Exception as e:
                log.error("health_loop_error", error=str(e)[:60])
            await asyncio.sleep(30)

    async def _drift_check_loop(self):
        """Verifica drift e dispara retrain se necessário."""
        while self._running:
            try:
                if self.drift_detector.initialized:
                    report = self.drift_detector.check()
                    if report and report.retrain_recommended:
                        log.warning("drift_retrain_triggered",
                                    score=report.overall_score, severity=report.severity)
                        await self._retrain_all()
                        await self.nova_bridge.publish_alert("drift_retrain", {
                            "score": report.overall_score,
                            "severity": report.severity,
                            "drifted_features": report.drifted_features[:5],
                        })
            except Exception as e:
                log.error("drift_check_error", error=str(e)[:60])
            await asyncio.sleep(300)

    async def _retrain_loop(self):
        """Retreina periodicamente (6h) ou sob demanda."""
        await asyncio.sleep(300)
        while self._running:
            # Verificar comando do NOVA
            if self.redis:
                try:
                    if await self.redis.exists("nexus:cmd:retrain"):
                        await self.redis.delete("nexus:cmd:retrain")
                        await self._retrain_all()
                except Exception:
                    pass
            await asyncio.sleep(6 * 3600)

    async def _retrain_all(self):
        log.info("nexus_retrain_start")
        self._stats["retrains"] += 1
        for symbol in ["BTC/USDT", "ETH/USDT", "SOL/USDT"]:
            try:
                df = await self.data.fetch_ohlcv(symbol, "1h", limit=500)
                if df is not None and len(df) >= 200:
                    df_feat   = self.features.build(df)
                    feat_cols = self.features.get_feature_cols(df_feat)
                    ok = self.ensemble.fit(df_feat, feat_cols)
                    if ok:
                        # Atualiza referência do drift detector
                        self.drift_detector.update_reference(df_feat, feat_cols)
                        log.info("nexus_retrain_ok", symbol=symbol)
                        break
            except Exception as e:
                log.error("retrain_error", symbol=symbol, error=str(e)[:60])

    # ── Interface pública ──────────────────────────────────────────────

    def get_latest(self, symbol: str = None):
        if symbol:
            return self._latest.get(symbol)
        return dict(self._latest)

    def get_signals_above(self, threshold: float = 0.50) -> list:
        return [
            {"symbol": sym, "signal": s["signal"],
             "confidence": s["confidence"], "regime": s["regime"],
             "liquidity": s.get("liquidity_score", 0),
             "whale": s.get("whale_activity_detected", False)}
            for sym, s in self._latest.items()
            if s.get("confidence", 0) >= threshold
               and self.circuit_breaker.allows_signal()
        ]

    @property
    def stats(self) -> dict:
        return {**self._stats,
                "circuit_breaker": self.circuit_breaker.get_status().state,
                "drift_score":     self.drift_detector.get_score(),
                "cached_symbols":  len(self._latest)}
'''

# ══════════════════════════════════════════════════════════════════════════
# nexus/go_bridge_guide.md — Guia de integração Go ↔ Python
# ══════════════════════════════════════════════════════════════════════════
FILES["docs/go_python_bridge.md"] = '''\
# NEXUS ↔ NOVA: Guia de Integração Go ↔ Python

## Comparativo de Protocolos

| Protocolo | Latência | Persistência | Tipagem | Melhor Para |
|-----------|----------|--------------|---------|-------------|
| **Redis Streams** | ~1ms | ✅ Sim | JSON | Sinais assíncronos (PRINCIPAL) |
| **ZeroMQ PUB/SUB** | <0.5ms | ❌ Não | Binário | Alertas urgentes, ticks |
| **gRPC** | ~2ms | ❌ Não | Protobuf | RPC síncrono, commands |
| **REST/HTTP** | ~10ms | ❌ Não | JSON | Queries esporádicas, config |
| **Unix Socket** | <0.1ms | ❌ Não | Manual | IPC mesma máquina |

## Arquitetura Recomendada

```
┌─────────────────────────────────────────────────────────────────┐
│                    NEXUS (Python 3.11)                          │
│  Port 8001: FastAPI REST  |  Port 5557: ZeroMQ PUB             │
│  Port 50052: gRPC Server  |  Redis: Streams Producer           │
└──────────────┬──────────────────┬───────────────────────────────┘
               │                  │
    ┌──────────▼──────────┐  ┌───▼──────────────────────────────┐
    │   Redis (Broker)    │  │   ZeroMQ (Fire & Forget)         │
    │  nexus:signals      │  │   tcp://localhost:5557            │
    │  nexus:regime       │  │   Tópicos: signal.*, alert.*,    │
    │  nexus:health       │  │   regime.*                        │
    │  nexus:alerts       │  └────────────────┬─────────────────┘
    │  nova:commands ◄────┤                   │
    └──────────┬──────────┘                   │
               │                              │
┌──────────────▼──────────────────────────────▼──────────────────┐
│                    NOVA (Go)                                     │
│  Consumer Group: nova-consumer                                   │
│  ZeroMQ SUB: tcp://localhost:5557                               │
│  HTTP Client → NEXUS :8001 (queries)                           │
│  gRPC Client → NEXUS :50052 (commands)                         │
└─────────────────────────────────────────────────────────────────┘
```

## 1. Redis Streams (PRINCIPAL — Use Sempre)

### Python (NEXUS publica):
```python
# Já implementado em nova_bridge.py
await redis.xadd("nexus:signals", payload, maxlen=2000)
```

### Go (NOVA consome):
```go
// internal/connectors/nexus_consumer.go
package connectors

import (
    "context"
    "encoding/json"
    "github.com/redis/go-redis/v9"
)

type NexusConsumer struct {
    redis     *redis.Client
    groupName string
    consumer  string
}

func NewNexusConsumer(redisClient *redis.Client) *NexusConsumer {
    return &NexusConsumer{
        redis:     redisClient,
        groupName: "nova-consumer",
        consumer:  "nova-1",
    }
}

func (n *NexusConsumer) Start(ctx context.Context, handler func(signal map[string]interface{})) error {
    // Criar consumer group se não existir
    n.redis.XGroupCreateMkStream(ctx, "nexus:signals", n.groupName, "0")

    for {
        msgs, err := n.redis.XReadGroup(ctx, &redis.XReadGroupArgs{
            Group:    n.groupName,
            Consumer: n.consumer,
            Streams:  []string{"nexus:signals", ">"},
            Count:    10,
            Block:    2000, // 2s timeout
        }).Result()

        if err != nil && err != redis.Nil {
            return err
        }

        for _, stream := range msgs {
            for _, msg := range stream.Messages {
                var signal map[string]interface{}
                if full, ok := msg.Values["full"].(string); ok {
                    json.Unmarshal([]byte(full), &signal)
                } else {
                    signal = make(map[string]interface{})
                    for k, v := range msg.Values {
                        signal[k] = v
                    }
                }

                handler(signal)

                // ACK
                n.redis.XAck(ctx, "nexus:signals", n.groupName, msg.ID)
            }
        }
    }
}

// Envia comando para o NEXUS
func (n *NexusConsumer) SendCommand(ctx context.Context, command string, data map[string]interface{}) error {
    payload := map[string]interface{}{
        "command": command,
    }
    for k, v := range data {
        payload[k] = v
    }
    return n.redis.XAdd(ctx, &redis.XAddArgs{
        Stream: "nova:commands",
        Values: payload,
    }).Err()
}
```

## 2. ZeroMQ PUB/SUB (Alertas Urgentes)

### Python (NEXUS — já em nova_bridge.py):
```python
import zmq.asyncio as azmq
ctx  = azmq.Context()
sock = ctx.socket(zmq.PUB)
sock.bind("tcp://0.0.0.0:5557")
await sock.send_multipart([b"signal.BTCUSDT", json.dumps(signal).encode()])
```

### Go (NOVA):
```go
// go get github.com/pebbe/zmq4
import zmq "github.com/pebbe/zmq4"

func StartZMQListener(handler func(topic, payload string)) {
    ctx, _ := zmq.NewContext()
    sub, _ := ctx.NewSocket(zmq.SUB)
    sub.Connect("tcp://localhost:5557")
    sub.SetSubscribe("signal.")
    sub.SetSubscribe("alert.")
    sub.SetSubscribe("regime.")

    for {
        parts, _ := sub.RecvMessageBytes(0)
        if len(parts) >= 2 {
            topic   := string(parts[0])
            payload := string(parts[1])
            handler(topic, payload)
        }
    }
}
```

## 3. gRPC (Comandos Tipados)

### Proto file (nexus.proto):
```protobuf
syntax = "proto3";
package nexus;

service NexusService {
    rpc GetSignal(SignalRequest) returns (SignalResponse);
    rpc GetHealth(HealthRequest) returns (HealthResponse);
    rpc SendCommand(CommandRequest) returns (CommandResponse);
    rpc StreamSignals(StreamRequest) returns (stream SignalResponse);
}

message SignalRequest { string symbol = 1; string timeframe = 2; }
message SignalResponse {
    string signal_id  = 1;
    string symbol     = 2;
    string signal     = 3;
    float  confidence = 4;
    string regime     = 5;
    float  liquidity  = 6;
    bool   whale      = 7;
    string full_json  = 8; // TimeSeal 2.0 completo
}
message CommandRequest { string command = 1; string payload = 2; }
message CommandResponse { bool success = 1; string message = 2; }
```

### Go consumer gRPC:
```go
// conn, _ := grpc.Dial("localhost:50052", grpc.WithInsecure())
// client  := pb.NewNexusServiceClient(conn)
// resp, _ := client.GetSignal(ctx, &pb.SignalRequest{Symbol: "BTC/USDT"})
```

## 4. Decisão: Qual Usar?

```
┌─────────────────────────────────────────────────────┐
│ Você quer...                    │ Use                │
├─────────────────────────────────┼────────────────────┤
│ Receber sinais de trading       │ Redis Streams ✅   │
│ Alertas de circuit breaker      │ ZeroMQ + Redis ✅  │
│ Consultar sinal específico      │ HTTP REST          │
│ Enviar comando ao NEXUS         │ Redis Stream       │
│ RPC tipado (produção)           │ gRPC               │
│ Máxima performance <0.5ms       │ ZeroMQ             │
│ Debug / desenvolvimento         │ HTTP REST          │
└─────────────────────────────────┴────────────────────┘
```

## 5. requirements.txt para NEXUS 2.0

```
# Core
fastapi>=0.109.0
uvicorn[standard]>=0.27.0
pydantic>=2.5.0

# Data
ccxt>=4.2.0
pandas>=2.1.0
numpy>=1.26.0

# ML Ensemble
lightgbm>=4.2.0
xgboost>=2.0.3
scikit-learn>=1.4.0
joblib>=1.3.0

# Async
aiohttp>=3.9.0
aioredis>=2.0.1  # ou redis[asyncio]>=5.0.0
redis[asyncio]>=5.0.0

# Observabilidade
structlog>=24.1.0
psutil>=5.9.0

# Bridge (comunicação com Go)
pyzmq>=25.1.2       # ZeroMQ
grpcio>=1.60.0       # gRPC
grpcio-tools>=1.60.0 # Geração de código proto
protobuf>=4.25.0

# Opcionais (GPU/extras)
# torch>=2.1.0       # GPU drift detection
# GPUtil>=1.4.0      # GPU metrics
```
'''

# ══════════════════════════════════════════════════════════════════════════
# run_nexus_v2.py — Entry point
# ══════════════════════════════════════════════════════════════════════════
FILES["nexus/run_nexus_v2.py"] = '''\
"""
NEXUS 2.0 — Entry Point
"""
import argparse
import asyncio
import uvicorn
from .nexus_engine_v2 import NexusEngine
from .signal_api_v2 import create_nexus_app_v2


async def run_nexus(host: str = "0.0.0.0", port: int = 8001,
                    testnet: bool = True):
    """Inicia NEXUS 2.0 completo."""
    import redis.asyncio as aioredis

    # Redis
    redis = None
    try:
        redis = await aioredis.from_url(
            "redis://localhost:6379", encoding="utf-8", decode_responses=True
        )
        await redis.ping()
        print("✅ Redis conectado")
    except Exception as e:
        print(f"⚠️  Redis offline: {e} — operando sem cache/bridge")

    # Engine
    engine = NexusEngine(
        config={"binance_testnet": testnet, "zmq_port": 5557},
        redis=redis,
    )

    # API
    app = create_nexus_app_v2(engine)

    # Iniciar engine em background
    async def lifespan():
        asyncio.create_task(engine.start())

    asyncio.create_task(lifespan())

    # Uvicorn
    config = uvicorn.Config(app, host=host, port=port,
                             log_level="info", access_log=False)
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--no-testnet", action="store_true")
    args = parser.parse_args()

    print("\\n🚀 Iniciando NEXUS Signal Engine v2.0...")
    asyncio.run(run_nexus(args.host, args.port, not args.no_testnet))
'''


# ══════════════════════════════════════════════════════════════════════════
# GERADOR PRINCIPAL
# ══════════════════════════════════════════════════════════════════════════
def create_all():
    import os
    _here = os.path.abspath(os.getcwd())
    BASE = _here if os.path.basename(_here).lower() == "shaka" else \
           os.path.join(os.path.expanduser("~"), "shaka")

    print(f"\n{'='*65}")
    print("  SHAKA ECOSYSTEM — gen_02_nexus_signal_v2.py")
    print("  Gerando NEXUS Signal Engine v2.0")
    print(f"  Destino: {BASE}/nexus/")
    print(f"{'='*65}\n")

    os.makedirs(os.path.join(BASE, "models", "nexus"), exist_ok=True)
    os.makedirs(os.path.join(BASE, "docs"), exist_ok=True)

    created = skipped = errors = 0
    for filepath, content in FILES.items():
        full_path = os.path.join(BASE, filepath)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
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

    print(f"\n{'='*65}")
    print(f"  ✅ Criados:   {created}")
    print(f"  ⏭️  Ignorados: {skipped}")
    print(f"  ❌ Erros:     {errors}")
    print(f"{'='*65}")
    print("""
  NEXUS 2.0 — NOVOS COMPONENTES:
  ─────────────────────────────────────────────────────────────
  ├── drift_detector.py      PSI + KL-Divergence + auto-retrain
  ├── circuit_breaker.py     5 triggers + 3 estados + listeners
  ├── liquidity_scorer.py    Amihud + Kyle Lambda + slippage est.
  ├── funding_tracker.py     Funding rates perpétuas (Binance API)
  ├── funding_tracker.py     Whale detector via CVD + volume delta
  ├── confidence_decay.py    Decay exponencial por regime/tempo
  ├── nova_bridge.py         Redis Streams + ZeroMQ + cmd listener
  ├── timeseal_v2.py         TimeSeal 2.0 com ~40 campos
  ├── health_v2.py           Health check avançado (drift, freshness)
  ├── signal_api_v2.py       8 novos endpoints + WebSocket + metrics
  ├── nexus_engine_v2.py     Orquestrador v2 completo
  └── docs/go_python_bridge.md  Guia Redis/ZMQ/gRPC para NOVA Go

  CONEXÃO COM NOVA (Go):
  ─────────────────────────────────────────────────────────────
  Redis Streams → nexus:signals (sinais completos, persistidos)
  ZeroMQ PUB    → tcp://0.0.0.0:5557 (alertas sub-ms)
  FastAPI REST  → http://0.0.0.0:8001 (queries, controle)
  Redis Stream  ← nova:commands (NOVA → NEXUS comandos)

  INICIAR:
  ─────────────────────────────────────────────────────────────
  cd shaka && python3 -m nexus.run_nexus_v2
  curl http://localhost:8001/health
  curl http://localhost:8001/circuit-breaker
  curl http://localhost:8001/drift
  curl http://localhost:8001/signal/BTCUSDT
""")


if __name__ == "__main__":
    create_all()
