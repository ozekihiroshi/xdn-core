#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:$PATH"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/cargo-target/xdn-core}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR"

cargo build -p origin-node -p edge-node

# For local single-machine testing (especially WSL2 mirrored networking), bind loopback
# so bidirectional UDP works cleanly with ICE-Lite. Override via env vars for LAN/cloud.
export XDN_ORIGIN_INGEST_UDP="${XDN_ORIGIN_INGEST_UDP:-127.0.0.1:10000}"
export XDN_EDGE_VIEWER_UDP="${XDN_EDGE_VIEWER_UDP:-127.0.0.1:11000}"

"$CARGO_TARGET_DIR/debug/origin-node" &
ORIGIN_PID=$!
"$CARGO_TARGET_DIR/debug/edge-node" &
EDGE_PID=$!

cleanup() {
  kill "$ORIGIN_PID" "$EDGE_PID" 2>/dev/null || true
}
trap cleanup INT TERM EXIT

echo ""
echo "Ready! Open both pages in your browser:"
echo "  1) WHIP Publisher : http://127.0.0.1:8080/"
echo "  2) WHEP Viewer    : http://127.0.0.1:8081/"
echo "  Metrics           : http://127.0.0.1:8080/metrics  |  http://127.0.0.1:8081/metrics"
echo "Press Ctrl+C to stop both nodes."
echo ""

wait "$ORIGIN_PID" "$EDGE_PID"
