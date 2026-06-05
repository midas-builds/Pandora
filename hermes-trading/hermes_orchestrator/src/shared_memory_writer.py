"""
Shared Memory Writer — atomic write to /dev/shm/hermes/hermes_state.json

Escrita atomica: escrever em tmp -> rename. Nunca corrompe o arquivo.
Rust Executor le este arquivo via shared_memory/state_reader.rs.

Uso:
    writer = SharedMemoryWriter()
    writer.write_state(timeseal, version=42)
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

logger = logging.getLogger(__name__)

SHM_DIR = Path(os.getenv("SHM_DIR", "/dev/shm/hermes"))
SHM_FILE = SHM_DIR / "hermes_state.json"


class SharedMemoryWriter:
    """
    Escrita atomica de estado compartilhado.

    O Rust Executor le /dev/shm/hermes/hermes_state.json a cada ciclo
    para obter o estado mais recente do Hermes.
    """

    PATH = SHM_FILE

    def __init__(self):
        """Garantir que o diretorio existe."""
        SHM_DIR.mkdir(parents=True, exist_ok=True)
        logger.info(f"SharedMemoryWriter: {SHM_FILE}")

    def write_state(self, timeseal, version: int) -> None:
        """
        Escrever estado do Hermes atomicamente.

        1. Serializa para JSON
        2. Escreve em arquivo .tmp
        3. os.replace() = rename atomico no Linux

        Args:
            timeseal: TimeSeal com estado atual
            version: Numero de versao incremental
        """
        state = self._build_state(timeseal, version)

        # Escrita atomica: tmp -> rename
        tmp = self.PATH.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(state))
            os.replace(str(tmp), str(self.PATH))
            logger.debug(f"Shared memory written (v{version})")
        except OSError as e:
            logger.error(f"Failed to write shared memory: {e}")

    def _build_state(self, timeseal, version: int) -> dict:
        """Construir dicionario de estado para o Executor."""
        return {
            "macro_trend": self._derive_macro_trend(timeseal),
            "regime": timeseal.regime,
            "max_leverage": timeseal.regime_adjusted_max_leverage,
            "session": timeseal.session_state,
            "pause_windows_active": timeseal.pause_window_active,
            "failsafe_enabled": False,
            "written_at_ms": int(time.time() * 1000),
            "version": version,
        }

    def _derive_macro_trend(self, timeseal) -> str:
        """Derivar tendencia macro do regime."""
        regime = timeseal.regime.lower()
        if "up" in regime:
            return "BULLISH"
        elif "down" in regime:
            return "BEARISH"
        elif "risk_on" in regime:
            return "BULLISH"
        elif "risk_off" in regime:
            return "BEARISH"
        elif "volatile" in regime:
            return "VOLATILE"
        elif "systemic" in regime:
            return "CRISIS"
        else:
            return "NEUTRAL"
