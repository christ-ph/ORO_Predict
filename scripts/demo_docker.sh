#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/init_env.sh
# Do not start scheduler until the demonstration model is trained.
docker compose up -d --build db api gateway
# Seed is permitted only on a separate demonstration database.
docker compose exec -T api python -m oro.cli demo
MODEL=$(docker compose exec -T api python -m oro.cli train)
VERSION=$(printf '%s' "$MODEL" | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"])')
docker compose exec -T api python -m oro.cli promote "$VERSION"
docker compose up -d worker scheduler
TOKEN=$(docker compose exec -T api python -m oro.cli token --scope 'prediction:write prediction:read' --minutes 60)
PORT=$(grep '^ORO_PORT=' .env | cut -d= -f2-)
for i in {1..30}; do curl -fsS "http://127.0.0.1:${PORT:-8082}/api/v1/health/live" >/dev/null 2>&1 && break; sleep 1; done
curl --fail-with-body -sS -X POST "http://127.0.0.1:${PORT:-8082}/api/v1/predictions" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"zone_id":"demo-zone-1","horizon_h":24}'
printf '\n'
