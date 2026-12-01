#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -e .env ]]; then echo '.env existe déjà (conservé).'; exit 0; fi
umask 077
python3 - <<'PY'
import secrets
from pathlib import Path
p=Path('.env.example').read_text()
for k in ('JWT_SECRET','POSTGRES_PASSWORD','GRAFANA_ADMIN_PASSWORD'):
    p=p.replace(k+'=\n',k+'='+secrets.token_hex(32)+'\n')
Path('.env').write_text(p)
PY
echo '.env créé ; ne pas partager ni versionner.'
