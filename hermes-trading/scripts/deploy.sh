#!/usr/bin/env bash
# deploy.sh — full stack deployment (Docker services + systemd Rust services)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "=== Hermes Full Stack Deploy ==="

# ── Validate env ──────────────────────────────────────────────────────────────
[ -f "$PROJECT_ROOT/.env" ] || { echo "ERROR: .env missing (copy from .env.example)"; exit 1; }

# ── Init database ─────────────────────────────────────────────────────────────
echo "Initialising TimescaleDB schema…"
source "$PROJECT_ROOT/.env"
psql "$DATABASE_URL" -f "$SCRIPT_DIR/init_db.sql" \
    && echo "  ✓ Database schema ready" \
    || echo "  ⚠ DB init failed (may already exist)"

# ── Bootstrap RAG ─────────────────────────────────────────────────────────────
echo "Bootstrapping ChromaDB RAG…"
python3 "$SCRIPT_DIR/rag_bootstrap.py" && echo "  ✓ RAG ready"

# ── Start Docker services ─────────────────────────────────────────────────────
echo "Starting Docker services…"
docker compose -f "$PROJECT_ROOT/docker-compose.yml" up -d \
    timescaledb redis chromadb ml_engine hermes_orchestrator grafana prometheus

echo ""
docker compose -f "$PROJECT_ROOT/docker-compose.yml" ps

# ── Deploy Rust systemd services ──────────────────────────────────────────────
echo "Deploying Rust systemd services…"
sudo bash "$SCRIPT_DIR/install_systemd.sh"

echo ""
echo "=== Deploy complete ==="
echo "Run: $SCRIPT_DIR/health_check.sh"
