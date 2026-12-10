#!/usr/bin/env bash
# Интерактивный psql к хранилищу или одна команда:
#   ./scripts/psql.sh
#   ./scripts/psql.sh -c "SELECT count(*) FROM ods.occurrence"
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
if [ "$#" -gt 0 ]; then
  docker compose exec -T dwh psql -U "$DWH_USER" -d "$DWH_DB" -P pager=off "$@"
else
  docker compose exec dwh psql -U "$DWH_USER" -d "$DWH_DB"
fi
