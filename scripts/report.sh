#!/usr/bin/env bash
# Печатает состояние всех слоёв хранилища (sql/report.sql).
#   ./scripts/report.sh                         — на экран
#   ./scripts/report.sh | tee evidence/xx.txt   — на экран и в файл
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
docker compose exec -T dwh psql -U "$DWH_USER" -d "$DWH_DB" -q -f - < sql/report.sql
