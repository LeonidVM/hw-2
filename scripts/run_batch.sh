#!/usr/bin/env bash
# Запускает DAG на одном пакете и ждёт завершения.
#   ./scripts/run_batch.sh file sample_data/demo-2026-12-01.jsonl.gz
#   ./scripts/run_batch.sh api
# Код выхода: 0 — success, 1 — failed.
# docker compose exec получает < /dev/null, чтобы не «съедать» команды, вставленные в терминал следом.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

DAG_ID="gbif_felidae_incremental"
SOURCE="${1:?Укажите источник: file или api}"

if [ "$SOURCE" = "file" ]; then
  FILE="${2:?Укажите файл пакета, например sample_data/demo-2026-12-01.jsonl.gz}"
  CONF="{\"source\": \"file\", \"batch_file\": \"$FILE\"}"
  TAG="$(basename "$FILE" .jsonl.gz)"
else
  CONF='{"source": "api"}'
  TAG="api"
fi
RUN_ID="hw2__${TAG}__$(date +%Y%m%dT%H%M%S)"

meta_sql() {
  docker compose exec -T airflow-db psql -U "$AIRFLOW_DB_USER" -d "$AIRFLOW_DB_NAME" -tA -c "$1" < /dev/null
}

echo "Запускаю DAG $DAG_ID: run_id=$RUN_ID"
echo "Параметры: $CONF"
for attempt in 1 2 3 4 5 6 7 8 9 10; do
  if OUTPUT="$(docker compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" \
       --run-id "$RUN_ID" --conf "$CONF" < /dev/null 2>&1)"; then
    break
  fi
  if [ "$attempt" = "10" ]; then
    echo "Не удалось запустить DAG. Последний ответ Airflow:"
    echo "$OUTPUT" | tail -5
    exit 1
  fi
  echo "  DAG ещё не загружен планировщиком, жду 15 с... ($attempt/10)"
  sleep 15
done

STATE=""
while true; do
  STATE="$(meta_sql "select state from dag_run where dag_id='$DAG_ID' and run_id='$RUN_ID'")"
  DONE="$(meta_sql "select count(*) filter (where state in ('success','failed','upstream_failed','skipped')) || '/' || count(*) from task_instance where dag_id='$DAG_ID' and run_id='$RUN_ID'")"
  printf "\r  состояние: %-8s задач завершено: %s   " "$STATE" "$DONE"
  if [ "$STATE" = "success" ] || [ "$STATE" = "failed" ]; then
    break
  fi
  sleep 5
done
echo
echo
echo "Задачи запуска $RUN_ID:"
meta_sql "select rpad(task_id, 20) || ' ' || coalesce(state, '-') from task_instance where dag_id='$DAG_ID' and run_id='$RUN_ID' order by start_date nulls last"
echo
if [ "$STATE" = "success" ]; then
  echo "ИТОГ: success"
else
  echo "ИТОГ: failed (подробности — в логах задачи в UI: http://localhost:${AIRFLOW_WEB_PORT:-8080})"
  exit 1
fi
