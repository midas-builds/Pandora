#!/usr/bin/env bash
# health_check.sh — verify all Hermes components are running
set -euo pipefail

OK=0; FAIL=0

check() {
    local name="$1"; local cmd="$2"
    if eval "$cmd" &>/dev/null; then
        echo "  ✓ $name"
        ((OK++)) || true
    else
        echo "  ✗ $name  FAILED"
        ((FAIL++)) || true
    fi
}

echo "=== Hermes Health Check ==="
echo ""
echo "── Systemd Services ──"
check "hermes-collector" "systemctl is-active --quiet hermes-collector"
check "hermes-executor"  "systemctl is-active --quiet hermes-executor"

echo ""
echo "── Docker Services ──"
check "timescaledb"       "docker compose ps timescaledb | grep -q 'running'"
check "redis"             "docker compose ps redis       | grep -q 'running'"
check "chromadb"          "docker compose ps chromadb    | grep -q 'running'"
check "ml_engine"         "curl -sf http://localhost:8000/health"
check "hermes_orchestrator" "docker compose ps hermes_orchestrator | grep -q 'running'"
check "grafana"           "curl -sf http://localhost:3000/api/health"

echo ""
echo "── Connectivity ──"
check "ML Engine API"     "curl -sf http://localhost:8000/health | grep -q ok"
check "Redis PING"        "redis-cli ping | grep -q PONG"

echo ""
echo "══════════════════════════"
echo "  PASS: $OK   FAIL: $FAIL"
echo "══════════════════════════"
[ "$FAIL" -eq 0 ] && exit 0 || exit 1
