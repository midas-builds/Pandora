#!/usr/bin/env python3
"""
CHECKLIST DE VALIDAÇÃO FINAL — Hermes Trading System
Valida todos os 24 prompts e componentes do sistema.

Uso: python3 scripts/final_validation.py
"""

import os
import sys
import json
import subprocess
from pathlib import Path
from datetime import datetime

# ═══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════════════════

PROJECT_ROOT = Path(__file__).parent.parent
TIMESTAMP = datetime.now().isoformat()

COLORS = {
    "PASS": "\033[92m",     # Green
    "FAIL": "\033[91m",     # Red
    "WARN": "\033[93m",     # Yellow
    "INFO": "\033[94m",     # Blue
    "RESET": "\033[0m",
}

class Validator:
    def __init__(self):
        self.results = {}
        self.total = 0
        self.passed = 0

    def check(self, name, fn, critical=True):
        """Run a validation check."""
        self.total += 1
        try:
            result = fn()
            status = "PASS" if result else "FAIL"
            color = COLORS["PASS"] if result else (COLORS["FAIL"] if critical else COLORS["WARN"])
            self.results[name] = (status, result)
            if result:
                self.passed += 1
            print(f"{color}[{status}]{COLORS['RESET']} {name}")
            return result
        except Exception as e:
            self.results[name] = ("ERROR", str(e))
            print(f"{COLORS['FAIL']}[ERROR]{COLORS['RESET']} {name}: {e}")
            return False

    def report(self):
        """Print final report."""
        print("\n" + "="*80)
        print("FINAL VALIDATION REPORT")
        print("="*80)
        print(f"Timestamp: {TIMESTAMP}")
        print(f"Total checks: {self.total}")
        print(f"Passed: {self.passed}/{self.total} ({100*self.passed/self.total:.1f}%)")
        print()

        # Group by status
        passed = [k for k, (s, _) in self.results.items() if s == "PASS"]
        failed = [k for k, (s, _) in self.results.items() if s == "FAIL"]
        errors = [k for k, (s, _) in self.results.items() if s == "ERROR"]

        if passed:
            print(f"{COLORS['PASS']}✓ PASSED ({len(passed)}):{COLORS['RESET']}")
            for name in passed:
                print(f"  • {name}")

        if failed:
            print(f"\n{COLORS['WARN']}⚠ FAILED ({len(failed)}):{COLORS['RESET']}")
            for name in failed:
                print(f"  • {name}")

        if errors:
            print(f"\n{COLORS['FAIL']}✗ ERRORS ({len(errors)}):{COLORS['RESET']}")
            for name in errors:
                print(f"  • {name}: {self.results[name][1]}")

        print("\n" + "="*80)
        return len(failed) == 0 and len(errors) == 0

# ═══════════════════════════════════════════════════════════════════════════════
# VALIDATIONS
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    v = Validator()

    print(f"\n{COLORS['INFO']}=== HERMES TRADING SYSTEM — FINAL VALIDATION ==={COLORS['RESET']}\n")

    # ── PROTO FILES ──────────────────────────────────────────────────────────
    print(f"{COLORS['INFO']}PROTO FILES{COLORS['RESET']}")
    v.check(
        "collector_data.proto exists",
        lambda: (PROJECT_ROOT / "proto" / "collector_data.proto").exists()
    )
    v.check(
        "executor_control.proto exists",
        lambda: (PROJECT_ROOT / "proto" / "executor_control.proto").exists()
    )

    # ── TIMESCALEDB SCHEMA ───────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}DATABASE SCHEMA{COLORS['RESET']}")
    v.check(
        "init_db.sql exists",
        lambda: (PROJECT_ROOT / "scripts" / "init_db.sql").exists()
    )
    v.check(
        "init_db.sql has 14+ table definitions",
        lambda: open(PROJECT_ROOT / "scripts" / "init_db.sql").read().count("CREATE TABLE") >= 14
    )

    # ── RUST COLLECTOR ───────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}RUST COLLECTOR{COLORS['RESET']}")
    v.check(
        "Cargo.toml exists",
        lambda: (PROJECT_ROOT / "rust_collector" / "Cargo.toml").exists()
    )
    v.check(
        "config.toml exists",
        lambda: (PROJECT_ROOT / "rust_collector" / "config.toml").exists()
    )

    collector_modules = [
        "main.rs", "config.rs", "grpc_server.rs", "db_writer.rs",
        "websocket/binance.rs", "websocket/bybit.rs",
        "oracles/pyth.rs", "oracles/chainlink.rs", "oracles/deribit.rs", "oracles/coinglass.rs",
        "oracles/macro_data.rs", "oracles/fear_greed.rs", "oracles/whale_alert.rs", "oracles/etf_flows.rs",
        "oracles/news.rs", "economic_calendar.rs",
        "microstructure/vpin.rs", "microstructure/aggressor.rs", "microstructure/book_delta.rs", "microstructure/absorption.rs",
        "metrics/conflict_score.rs", "metrics/conviction_index.rs", "metrics/movement_energy.rs", "metrics/session_state.rs",
        "alerts/degradation.rs"
    ]

    for mod in collector_modules:
        v.check(
            f"collector/{mod} exists",
            lambda m=mod: (PROJECT_ROOT / "rust_collector" / "src" / m).exists()
        )

    # ── RUST COLLECTOR CARGO CHECK ──────────────────────────────────────────
    print(f"\n{COLORS['INFO']}RUST COLLECTOR BUILD{COLORS['RESET']}")
    def check_collector_build():
        result = subprocess.run(
            ["cargo", "check"],
            cwd=PROJECT_ROOT / "rust_collector",
            capture_output=True,
            timeout=120
        )
        return result.returncode == 0

    v.check(
        "cargo check (rust_collector) passes",
        check_collector_build
    )

    # ── RUST EXECUTOR ───────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}RUST EXECUTOR{COLORS['RESET']}")
    v.check(
        "Cargo.toml exists",
        lambda: (PROJECT_ROOT / "rust_executor" / "Cargo.toml").exists()
    )

    executor_modules = [
        "main.rs", "config.rs",
        "state_machine/safety_states.rs", "state_machine/heartbeat_monitor.rs",
        "validation/pipeline.rs", "validation/oracle_check.rs", "validation/regime_guardrails.rs",
        "validation/session_check.rs", "validation/funding_check.rs", "validation/exposure_check.rs",
        "validation/hardcoded_rules.rs",
        "order/manager.rs", "order/partial_entry.rs", "order/trailing_stop.rs", "order/time_exit.rs",
        "signal/receiver.rs",
        "tactical/scalper.rs",
        "shadow/paper_trading.rs",
        "shared_memory/state_reader.rs",
        "grpc_client.rs"
    ]

    for mod in executor_modules:
        v.check(
            f"executor/{mod} exists",
            lambda m=mod: (PROJECT_ROOT / "rust_executor" / "src" / m).exists()
        )

    # ── RUST EXECUTOR CARGO CHECK ──────────────────────────────────────────
    print(f"\n{COLORS['INFO']}RUST EXECUTOR BUILD{COLORS['RESET']}")
    def check_executor_build():
        result = subprocess.run(
            ["cargo", "check"],
            cwd=PROJECT_ROOT / "rust_executor",
            capture_output=True,
            timeout=120
        )
        return result.returncode == 0

    v.check(
        "cargo check (rust_executor) passes",
        check_executor_build
    )

    # ── ML ENGINE ───────────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}ML ENGINE (Python){COLORS['RESET']}")

    ml_modules = [
        "nexus/regime_classifier.py", "nexus/correlation_tracker.py", "nexus/correlation_modifier.py",
        "nexus/feature_builder.py", "nexus/ensemble.py",
        "nexus/volume_profile.py", "nexus/sentiment_scorer.py", "nexus/deribit_features.py",
        "nexus/macro_features.py",
        "api/server.py",
        "grpc_client.py"
    ]

    for mod in ml_modules:
        v.check(
            f"ml_engine/{mod} exists",
            lambda m=mod: (PROJECT_ROOT / "ml_engine" / m).exists()
        )

    # ── HERMES ORCHESTRATOR ──────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}HERMES ORCHESTRATOR (Python){COLORS['RESET']}")

    orch_modules = [
        "src/orchestrator.py", "src/sub_agents.py", "src/rag_manager.py",
        "src/loss_autopsy.py", "src/hardcoded_rules_engine.py", "src/shared_memory_writer.py"
    ]

    for mod in orch_modules:
        v.check(
            f"hermes_orchestrator/{mod} exists",
            lambda m=mod: (PROJECT_ROOT / "hermes_orchestrator" / m).exists()
        )

    # ── SCRIPTS ──────────────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}DEPLOYMENT SCRIPTS{COLORS['RESET']}")

    scripts = [
        "scripts/install_systemd.sh",
        "scripts/rag_bootstrap.py",
        "scripts/deploy.sh",
        "scripts/health_check.sh",
        "scripts/init_db.sql"
    ]

    for script in scripts:
        v.check(
            f"{script} exists",
            lambda s=script: (PROJECT_ROOT / s).exists()
        )

    # ── DOCKER COMPOSE ───────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}DOCKER INFRASTRUCTURE{COLORS['RESET']}")

    v.check(
        "docker-compose.yml exists",
        lambda: (PROJECT_ROOT / "docker-compose.yml").exists()
    )
    v.check(
        "docker-compose.yml is valid YAML",
        lambda: _validate_yaml(PROJECT_ROOT / "docker-compose.yml")
    )

    # ── GRAFANA DASHBOARDS ───────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}GRAFANA DASHBOARDS{COLORS['RESET']}")

    dashboards = [
        "grafana/dashboards/hermes_main.json",
        "grafana/dashboards/hermes_session.json",
        "grafana/dashboards/hermes_autopsy.json",
        "grafana/dashboards/hermes_correlations.json"
    ]

    for dash in dashboards:
        v.check(
            f"{dash} exists",
            lambda d=dash: (PROJECT_ROOT / d).exists()
        )
        v.check(
            f"{dash} is valid JSON",
            lambda d=dash: _validate_json(PROJECT_ROOT / d),
            critical=False
        )

    # ── ENV CONFIGURATION ────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}CONFIGURATION{COLORS['RESET']}")

    v.check(
        ".env.example exists",
        lambda: (PROJECT_ROOT / ".env.example").exists()
    )
    v.check(
        ".env.example has 100+ lines",
        lambda: len(open(PROJECT_ROOT / ".env.example").readlines()) >= 100
    )

    # ── DOCUMENTATION ────────────────────────────────────────────────────────
    print(f"\n{COLORS['INFO']}DOCUMENTATION{COLORS['RESET']}")

    v.check(
        "PROGRESS.md exists",
        lambda: (PROJECT_ROOT / "PROGRESS.md").exists()
    )
    v.check(
        "PROGRESS.md tracks 20+ prompts",
        lambda: open(PROJECT_ROOT / "PROGRESS.md").read().count("Passo") >= 20
    )

    # ── PRINT REPORT ─────────────────────────────────────────────────────────
    success = v.report()

    return 0 if success else 1

# ═══════════════════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def _validate_yaml(path):
    try:
        import yaml
        with open(path) as f:
            yaml.safe_load(f)
        return True
    except Exception:
        return False

def _validate_json(path):
    try:
        import json
        with open(path) as f:
            json.load(f)
        return True
    except Exception:
        return False

if __name__ == "__main__":
    sys.exit(main())
