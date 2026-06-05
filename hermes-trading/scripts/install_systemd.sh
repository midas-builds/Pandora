#!/bin/bash
# install_systemd.sh — instala serviços systemd para Hermes Collector e Executor
# Uso: sudo HERMES_DIR=/opt/hermes HERMES_USER=ubuntu bash scripts/install_systemd.sh

set -e

HERMES_DIR="${HERMES_DIR:-/opt/hermes}"
HERMES_USER="${HERMES_USER:-ubuntu}"

echo "Installing systemd services…"
echo "  HERMES_DIR=$HERMES_DIR"
echo "  HERMES_USER=$HERMES_USER"

# ─────────────────────────────────────────────────────────────────────────────
# Build release binaries
# ─────────────────────────────────────────────────────────────────────────────

echo ""
echo "Building rust_collector…"
cd "$HERMES_DIR/rust_collector"
cargo build --release 2>&1 | tail -5
echo "✓ Collector OK"

echo ""
echo "Building rust_executor…"
cd "$HERMES_DIR/rust_executor"
cargo build --release 2>&1 | tail -5
echo "✓ Executor OK"

# ─────────────────────────────────────────────────────────────────────────────
# Create hermes-collector service
# ─────────────────────────────────────────────────────────────────────────────

echo ""
echo "Creating /etc/systemd/system/hermes-collector.service…"
cat > /etc/systemd/system/hermes-collector.service << 'EOF'
[Unit]
Description=Hermes Collector + Oracles (Rust)
After=network.target docker.service
Requires=docker.service
ExecStartPre=/bin/bash -c 'until docker exec hermes-redis redis-cli ping 2>/dev/null | grep -q PONG; do sleep 2; done'

[Service]
Type=simple
User=HERMES_USER_PLACEHOLDER
WorkingDirectory=HERMES_DIR_PLACEHOLDER/rust_collector
ExecStart=HERMES_DIR_PLACEHOLDER/rust_collector/target/release/hermes-collector
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal
SyslogIdentifier=hermes-collector
EnvironmentFile=HERMES_DIR_PLACEHOLDER/.env
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
CPUAffinity=0 1 2
Nice=-5

[Install]
WantedBy=multi-user.target
EOF

# ─────────────────────────────────────────────────────────────────────────────
# Create hermes-executor service
# ─────────────────────────────────────────────────────────────────────────────

echo "Creating /etc/systemd/system/hermes-executor.service…"
cat > /etc/systemd/system/hermes-executor.service << 'EOF'
[Unit]
Description=Hermes Executor Safety State Machine (Rust)
After=network.target docker.service hermes-collector.service
Requires=docker.service hermes-collector.service
ExecStartPre=/bin/bash -c 'until docker exec hermes-redis redis-cli ping 2>/dev/null | grep -q PONG; do sleep 2; done'

[Service]
Type=simple
User=HERMES_USER_PLACEHOLDER
WorkingDirectory=HERMES_DIR_PLACEHOLDER/rust_executor
ExecStart=HERMES_DIR_PLACEHOLDER/rust_executor/target/release/hermes-executor
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal
SyslogIdentifier=hermes-executor
EnvironmentFile=HERMES_DIR_PLACEHOLDER/.env
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
CPUAffinity=3 4
Nice=-10

[Install]
WantedBy=multi-user.target
EOF

# ─────────────────────────────────────────────────────────────────────────────
# Substitute placeholders
# ─────────────────────────────────────────────────────────────────────────────

echo "Substituting placeholders…"
sed -i "s|HERMES_DIR_PLACEHOLDER|$HERMES_DIR|g" /etc/systemd/system/hermes-collector.service
sed -i "s|HERMES_USER_PLACEHOLDER|$HERMES_USER|g" /etc/systemd/system/hermes-collector.service
sed -i "s|HERMES_DIR_PLACEHOLDER|$HERMES_DIR|g" /etc/systemd/system/hermes-executor.service
sed -i "s|HERMES_USER_PLACEHOLDER|$HERMES_USER|g" /etc/systemd/system/hermes-executor.service

# ─────────────────────────────────────────────────────────────────────────────
# Reload and enable
# ─────────────────────────────────────────────────────────────────────────────

echo ""
echo "Reloading systemd daemon…"
systemctl daemon-reload

echo "Enabling services…"
systemctl enable hermes-collector hermes-executor

echo ""
echo "✓ Systemd services installed successfully!"
echo ""
echo "Usage:"
echo "  systemctl start hermes-collector    # Start collector"
echo "  systemctl start hermes-executor     # Start executor"
echo "  systemctl status hermes-collector   # Check status"
echo "  journalctl -u hermes-collector -f   # Follow logs"
echo ""
