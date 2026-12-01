#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
D="backups/$(date -u +%Y%m%dT%H%M%SZ)"; mkdir -p "$D"
# Quiesce worker/scheduler; do not make admin promotions while taking backup.
docker compose stop scheduler worker
trap 'docker compose start worker scheduler' EXIT
docker compose exec -T db pg_dump -U oro -Fc oro > "$D/db.dump"
docker compose exec -T api tar -C /app/var -czf - artifacts > "$D/artifacts.tar.gz"
(cd "$D"; sha256sum db.dump artifacts.tar.gz > SHA256SUMS)
echo "Backup local non chiffré: $D ; chiffrer et transférer hors hôte."
