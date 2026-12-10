#!/usr/bin/env bash
# Полностью очищает хранилище (схемы meta, raw, ods, dds). Airflow и landing-файлы не трогает.
# Нужен, чтобы заново пройти демонстрацию с чистого листа.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
read -r -p "Удалить ВСЕ данные хранилища (meta, raw, ods, dds)? [y/N] " answer
if [ "$answer" != "y" ]; then echo "Отменено"; exit 0; fi
docker compose exec -T dwh psql -U "$DWH_USER" -d "$DWH_DB" \
  -c "DROP SCHEMA IF EXISTS dds, ods, raw, meta CASCADE;"
echo "Хранилище очищено. Следующий запуск DAG создаст схемы заново."
