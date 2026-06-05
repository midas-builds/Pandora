#!/usr/bin/env bash
# proto_gen.sh — generate Python gRPC stubs from shared proto definitions
# Usage: bash ml_engine/proto_gen.sh
# Run from the project root (hermes-trading/)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
PROTO_DIR="$PROJECT_ROOT/proto"
OUT_DIR="$SCRIPT_DIR/generated"

echo "=== Hermes ML Engine — Proto Stub Generator ==="
echo "Proto dir : $PROTO_DIR"
echo "Output dir: $OUT_DIR"
echo ""

# ── Check grpcio-tools is installed ──────────────────────────────────────────
python3 -c "import grpc_tools" 2>/dev/null || {
    echo "Installing grpcio-tools…"
    pip install grpcio-tools
}

# ── Create output directory ───────────────────────────────────────────────────
mkdir -p "$OUT_DIR"
touch "$OUT_DIR/__init__.py"

# ── Generate stubs ────────────────────────────────────────────────────────────
echo "Generating stubs from collector_data.proto…"
python3 -m grpc_tools.protoc \
    -I "$PROTO_DIR" \
    --python_out="$OUT_DIR" \
    --grpc_python_out="$OUT_DIR" \
    "$PROTO_DIR/collector_data.proto"

echo "Generating stubs from executor_control.proto…"
python3 -m grpc_tools.protoc \
    -I "$PROTO_DIR" \
    --python_out="$OUT_DIR" \
    --grpc_python_out="$OUT_DIR" \
    "$PROTO_DIR/executor_control.proto"

# ── Fix relative imports (grpc_tools generates absolute imports) ───────────────
# e.g. "import collector_data_pb2" → "from . import collector_data_pb2"
for f in "$OUT_DIR"/*_pb2_grpc.py; do
    sed -i 's/^import \(.*_pb2\) as/from . import \1 as/' "$f"
done

echo ""
echo "Generated files:"
ls -1 "$OUT_DIR"/*.py 2>/dev/null | xargs -I{} basename {}
echo ""
echo "✓ Proto stubs ready in ml_engine/generated/"
echo ""
echo "Usage in Python:"
echo "  from generated import collector_data_pb2, collector_data_pb2_grpc"
echo "  from generated import executor_control_pb2, executor_control_pb2_grpc"
