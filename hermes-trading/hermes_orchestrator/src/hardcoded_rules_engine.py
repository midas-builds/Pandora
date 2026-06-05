"""
Hardcoded Rules Engine — non-overridable pre-LLM guardrails.

Fluxo:
  1. check(timeseal) → HardcodedRuleResult (blocked or approved)
  2. analyze_pattern(autopsy) → se acuracia >=78% E amostra >=20, propoe regra
  3. approve_rule(rule_name, condition) → salva no DB + Redis

REGRAS SEMPRE RODAM ANTES DO LLM — LLM nao pode sobrescrever.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from datetime import datetime
import time

logger = logging.getLogger(__name__)


@dataclass
class HardcodedRuleResult:
    """Resultado do check de regras hardcoded."""
    blocked: bool = False
    rule_name: str = ""
    rules_applied_count: int = 0
    rules_applied_names: List[str] = field(default_factory=list)
    message: str = ""


@dataclass
class HardcodedRule:
    """Regra hardcoded do banco."""
    rule_id: str = ""
    rule_name: str = ""
    rule_source_flag: str = ""
    rule_condition_json: Dict[str, Any] = field(default_factory=dict)
    accuracy_pct: float = 0.0
    sample_size: int = 0
    active: bool = True
    created_at: str = ""
    approved_by: str = ""
    applied_count: int = 0


class HardcodedRulesEngine:
    """
    Motor de regras hardcoded.

    Regras sao carregadas do DB/Redis e avaliadas contra cada TimeSeal.
    """

    def __init__(self, redis_client=None, db_pool=None):
        self.redis = redis_client
        self.db = db_pool
        self._rules_cache: List[HardcodedRule] = []
        self._cache_ts: float = 0
        self._cache_ttl = 60  # recarregar a cada 60s

    async def check(self, timeseal) -> HardcodedRuleResult:
        """
        Avaliar todas as regras ativas contra o TimeSeal.

        Se qualquer regra match → bloqueia o trade.
        Se passar → retorna blocked=False com contagem de regras aplicaveis.
        """
        rules = await self._load_active_rules()
        applied_names = []

        for rule in rules:
            if self._matches(timeseal, rule):
                logger.info(
                    f"Hardcoded rule blocked: {rule.rule_name} | "
                    f"source: {rule.rule_source_flag} | "
                    f"symbol: {timeseal.symbol}"
                )
                await self._increment_applied_count(rule.rule_id)

                return HardcodedRuleResult(
                    blocked=True,
                    rule_name=rule.rule_name,
                    message=f"Blocked by rule: {rule.rule_name}",
                )

            # Regra nao bloqueou mas se aplica ao contexto
            if self._is_applicable(timeseal, rule):
                applied_names.append(rule.rule_name)

        return HardcodedRuleResult(
            blocked=False,
            rules_applied_count=len(applied_names),
            rules_applied_names=applied_names,
            message="All rules passed",
        )

    async def _load_active_rules(self) -> List[HardcodedRule]:
        """Carregar regras ativas do cache ou Redis/DB."""
        # Usar cache se ainda valido
        if self._rules_cache and (time.time() - self._cache_ts) < self._cache_ttl:
            return self._rules_cache

        # Tentar Redis primeiro
        if self.redis:
            try:
                rules_data = await self.redis.hgetall("hermes:hardcoded_rules")
                if rules_data:
                    self._rules_cache = []
                    for rule_name, condition_json in rules_data.items():
                        if isinstance(rule_name, bytes):
                            rule_name = rule_name.decode()
                        if isinstance(condition_json, bytes):
                            condition_json = condition_json.decode()
                        try:
                            condition = json.loads(condition_json)
                            self._rules_cache.append(HardcodedRule(
                                rule_name=rule_name,
                                rule_condition_json=condition,
                                active=True,
                            ))
                        except json.JSONDecodeError:
                            continue
                    self._cache_ts = time.time()
                    return self._rules_cache
            except Exception as e:
                logger.warning(f"Redis load rules failed: {e}")

        # Fallback: regras built-in (minimas para funcionamento)
        self._rules_cache = self._get_builtin_rules()
        self._cache_ts = time.time()
        return self._rules_cache

    def _get_builtin_rules(self) -> List[HardcodedRule]:
        """Regras built-in de fallback quando Redis/DB indisponivel."""
        return [
            HardcodedRule(
                rule_name="no_trade_volatile_regime",
                rule_source_flag="system",
                rule_condition_json={"regime": ["volatile", "systemic_risk"]},
                accuracy_pct=0.95,
                sample_size=1000,
                active=True,
            ),
            HardcodedRule(
                rule_name="no_trade_pause_window",
                rule_source_flag="system",
                rule_condition_json={"pause_window_active": True},
                accuracy_pct=0.90,
                sample_size=1000,
                active=True,
            ),
            HardcodedRule(
                rule_name="no_trade_oracle_unsafe",
                rule_source_flag="system",
                rule_condition_json={"price_oracle_safe": False},
                accuracy_pct=0.99,
                sample_size=500,
                active=True,
            ),
            HardcodedRule(
                rule_name="no_trade_circuit_breaker",
                rule_source_flag="system",
                rule_condition_json={"circuit_breaker_open": True},
                accuracy_pct=0.99,
                sample_size=500,
                active=True,
            ),
            HardcodedRule(
                rule_name="deribit_veto_respect",
                rule_source_flag="system",
                rule_condition_json={"deribit_veto_active": True},
                accuracy_pct=0.85,
                sample_size=200,
                active=True,
            ),
        ]

    def _matches(self, timeseal, rule: HardcodedRule) -> bool:
        """
        Verificar se o TimeSeal atende as condicoes de bloqueio da regra.
        """
        conditions = rule.rule_condition_json
        if not conditions:
            return False

        for field, value in conditions.items():
            # Get field value from timeseal
            ts_value = getattr(timeseal, field, None)
            if ts_value is None:
                continue

            if isinstance(value, list):
                # Lista de valores possiveis (ex: regimes)
                if ts_value in value:
                    return True
            elif isinstance(value, bool):
                if ts_value == value:
                    return True
            elif isinstance(value, dict) and len(value) == 1 and list(value.keys())[0] in ("__gt__", "__lt__"):
                # Handle operator-based dicts: {"field": {"__lt__": 0.2}}
                try:
                    op = list(value.keys())[0]
                    target = float(value[op])
                    ts_val_float = float(ts_value)
                    if op == "__gt__" and ts_val_float > target:
                        return True
                    if op == "__lt__" and ts_val_float < target:
                        return True
                except (ValueError, TypeError):
                    pass
            elif isinstance(value, (int, float)):
                try:
                    # Default to > for backwards compatibility
                    if float(ts_value) > float(value):
                        return True
                except (ValueError, TypeError):
                    pass
            else:
                if str(ts_value) == str(value):
                    return True

        return False

    def _is_applicable(self, timeseal, rule: HardcodedRule) -> bool:
        """Verificar se a regra se aplica ao contexto (mesmo sem bloquear)."""
        conditions = rule.rule_condition_json
        if not conditions:
            return False

        for field, value in conditions.items():
            ts_value = getattr(timeseal, field, None)
            if ts_value is None:
                continue

            if isinstance(value, list):
                if ts_value in value:
                    return True
            elif isinstance(value, bool):
                if ts_value == value:
                    return True
            elif isinstance(value, str):
                if str(ts_value) == value:
                    return True

        return False

    async def _increment_applied_count(self, rule_id: str) -> None:
        """Incrementar contador de aplicacao da regra."""
        if self.redis:
            try:
                # Increment in Redis (async pipeline)
                pipe = self.redis.pipeline()
                pipe.hincrby("hermes:hardcoded_rules_stats", rule_id, 1)
                await pipe.execute()
            except Exception as e:
                logger.debug(f"Failed to increment rule count: {e}")

    async def analyze_pattern(self, autopsy) -> None:
        """
        Analisar padrao de autopsia para possivel nova regra.

        Se acuracia >= 78% E amostra >= 20 → propoe nova regra via Telegram.
        """
        if not self.db:
            return

        try:
            patterns = await self.db.fetch(
                """
                SELECT flag, ml_regime, symbol, COUNT(*) as occurrences,
                       ROUND(AVG(CASE WHEN conflict_score > 0.3 THEN 1 ELSE 0 END), 3) as accuracy
                FROM loss_autopsy, unnest(warning_flags) AS flag
                WHERE symbol = $1 AND ml_regime = $2
                GROUP BY flag, ml_regime, symbol
                HAVING COUNT(*) >= 20
                """,
                autopsy.symbol,
                autopsy.ml_regime,
            )

            for pattern in patterns:
                accuracy = float(pattern["accuracy"])
                occurrences = int(pattern["occurrences"])

                if accuracy >= 0.78 and occurrences >= 20:
                    # Verificar se regra ja existe
                    existing = await self.db.fetchrow(
                        "SELECT rule_id FROM hardcoded_rules WHERE rule_name = $1",
                        f"auto_{pattern['flag']}_{pattern['ml_regime']}",
                    )

                    if not existing:
                        await self._propose_rule_via_telegram(pattern)
        except Exception as e:
            logger.warning(f"Pattern analysis error: {e}")

    async def _propose_rule_via_telegram(self, pattern) -> None:
        """
        Propor nova regra via Telegram para aprovacao do operador.
        """
        flag = pattern["flag"]
        regime = pattern["ml_regime"]
        symbol = pattern["symbol"]
        occurrences = pattern["occurrences"]
        accuracy = pattern["accuracy"]

        rule_name = f"auto_{flag}_{regime}_{symbol}"
        condition = {"regime": regime, "warning_flag": flag}

        message = (
            f"🔬 NOVA REGRA PROPOSTA\n"
            f"Flag: {flag}\n"
            f"Regime: {regime}\n"
            f"Simbolo: {symbol}\n"
            f"Ocorrencias: {occurrences}\n"
            f"Acuracia: {accuracy:.1%}\n"
            f"Condicao: {json.dumps(condition)}\n"
            f"Responda: 'aprovar {rule_name}' ou 'rejeitar {rule_name}'"
        )

        logger.info(f"Rule proposal: {message}")

        # TODO: enviar via Telegram
        # await telegram.send(message)

    async def approve_rule(self, rule_name: str, condition: dict) -> None:
        """
        Aprovar regra proposta.

        Salva no DB e publica no Redis para o Executor.
        """
        if not self.db:
            return

        try:
            # Salvar no DB
            await self.db.execute(
                """
                INSERT INTO hardcoded_rules
                    (rule_name, rule_source_flag, rule_condition_json,
                     accuracy_pct, sample_size, active, approved_by)
                VALUES ($1, 'autopsy_pattern', $2, 0.78, 20, TRUE, 'operator')
                ON CONFLICT (rule_name) DO UPDATE
                    SET active = TRUE, approved_by = 'operator'
                """,
                rule_name,
                json.dumps(condition),
            )

            # Publicar no Redis
            if self.redis:
                await self.redis.hset(
                    "hermes:hardcoded_rules",
                    rule_name,
                    json.dumps(condition),
                )

            logger.info(f"Rule approved: {rule_name}")
        except Exception as e:
            logger.error(f"Failed to approve rule {rule_name}: {e}")
