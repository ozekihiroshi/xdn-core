#!/usr/bin/env bash
# Demonstrates how an external service (e.g. a web app backend, game lounge,
# live event platform) integrates with a running xdn-core Docker cluster using
# only standard HTTP API calls.
set -euo pipefail

ORIGIN_URL="${ORIGIN_URL:-http://127.0.0.1:8080}"
STREAM_ID="${STREAM_ID:-1}"
AUTH_HEADER=()
if [ -n "${XDN_BEARER_TOKEN:-}" ]; then
  AUTH_HEADER=(-H "Authorization: Bearer ${XDN_BEARER_TOKEN}")
fi

echo "=== 1. Health check (Origin / Edge-1 / Edge-2) ==="
curl -sf "${ORIGIN_URL}/health"; echo ""
curl -sf "http://127.0.0.1:8081/health"; echo ""
curl -sf "http://127.0.0.1:8082/health"; echo ""

echo ""
echo "=== 2. Inspect dynamically registered Edges on Origin ==="
curl -sf "${AUTH_HEADER[@]}" "${ORIGIN_URL}/control/edges"; echo ""

echo ""
echo "=== 3. Ask Stream Manager for the least-loaded Edge for stream ${STREAM_ID} ==="
curl -sf "${AUTH_HEADER[@]}" "${ORIGIN_URL}/control/route/${STREAM_ID}"; echo ""

echo ""
echo "=== 4. Broadcast a synchronized DataChannel event from external app ==="
curl -sf "${AUTH_HEADER[@]}" \
  -X POST "${ORIGIN_URL}/control/streams/${STREAM_ID}/data" \
  -H "Content-Type: application/json" \
  -d '{"label":"events","data":"{\"type\":\"announcement\",\"text\":\"hello from external service\"}"}'; echo ""

echo ""
echo "=== 5. Check Origin & Edge metrics ==="
curl -sf "${ORIGIN_URL}/metrics"; echo ""
curl -sf "http://127.0.0.1:8081/metrics"; echo ""
curl -sf "http://127.0.0.1:8082/metrics"; echo ""
