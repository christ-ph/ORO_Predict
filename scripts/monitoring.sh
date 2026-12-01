#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p var
umask 077
docker compose exec -T api python -m oro.cli token --subject prometheus --scope metrics:read --minutes 10080 > var/prometheus-token
# Container user must be able to read the restricted-scope token.
chmod 644 var/prometheus-token
chmod 700 var
docker compose --profile monitoring up -d prometheus grafana
echo 'Prometheus 127.0.0.1:9090 ; Grafana 127.0.0.1:3000. Renouveler ce jeton tous les 7 jours.'
