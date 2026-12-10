"""
### ДЗ-2: GBIF «Кошачьи России» — инкрементальная загрузка raw → ods → dds

Каждый запуск обрабатывает **один пакет** — полный срез GBIF (из API или из зафиксированного файла):

1. `ensure_schema` — создаёт/обновляет схемы и таблицы (`sql/ddl.sql`), идемпотентно
2. `extract_to_landing` — фиксирует вход: файл из `sample_data/` или выгрузка API в `data/landing/`
3. `load_raw` — пакет в `raw.gbif_occurrence` как есть (повтор заменяет строки пакета)
4. `dq_batch` — проверки пакета **до** применения (пустой? резко сократился? много мусора?)
5. `merge_ods` — инкремент в `ods.occurrence`: новые / изменённые / удалённые, плохие → карантин
6. `dq_ods` — проверки ODS **после** применения (unique, not_null, диапазоны, допустимые значения)
7. `dbt_seed` → `dbt_snapshot` (SCD2) → `dbt_run` (модели dds) → `dbt_test`
8. `finalize_batch` — отметка об успехе в `meta.batch_log`

Параметры запуска: `source` (`file`/`api`), `batch_file`, `force_refetch`, `max_shrink_pct`.
"""
from __future__ import annotations

import logging
from contextlib import closing
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from gbif_etl import batches, dq, extract, landing, ods, raw, settings

log = logging.getLogger(__name__)

DBT = "/opt/dbt_venv/bin/dbt"
DBT_ARGS = ("--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt "
            "--target-path /tmp/dbt/target --log-path /tmp/dbt/logs")


def dwh_connection():
    return PostgresHook(postgres_conn_id=settings.DWH_CONN_ID).get_conn()


def mark_batch_failed(context) -> None:
    """on_failure_callback: фиксируем в журнале, на какой задаче упал пакет."""
    ti = context["task_instance"]
    batch = ti.xcom_pull(task_ids="extract_to_landing")
    if not batch:
        return
    try:
        with closing(dwh_connection()) as conn, conn:
            batches.finish(conn, batch["batch_id"], f"failed: {ti.task_id}")
    except Exception:  # колбэк не должен маскировать исходную ошибку
        log.exception("Не удалось записать статус failed в meta.batch_log")


@dag(
    dag_id="gbif_felidae_incremental",
    description="GBIF Felidae (RU): raw -> ods (инкремент) -> dds (dbt, SCD2)",
    schedule=None,                 # запуск вручную, по одному пакету (в проде: "@daily")
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,             # пакеты применяются строго по одному
    default_args={
        "owner": "hw2",
        "retries": 2,
        "retry_delay": pendulum.duration(seconds=30),
        "on_failure_callback": mark_batch_failed,
    },
    params={
        "source": Param("file", enum=["file", "api"],
                        description="file — зафиксированный пакет из sample_data/, api — свежий срез GBIF"),
        "batch_file": Param("sample_data/demo-2026-12-01.jsonl.gz", type="string",
                            description="Путь к пакету (для source=file), относительно корня проекта"),
        "force_refetch": Param(False, type="boolean",
                               description="api: выгрузить заново, даже если landing-файл за эту дату уже есть"),
        "max_shrink_pct": Param(50, type="integer", minimum=1, maximum=100,
                                description="Допустимое сокращение среза относительно прошлого пакета, %"),
    },
    tags=["hw2", "gbif", "incremental", "dbt", "scd2"],
    doc_md=__doc__,
)
def gbif_felidae_incremental():

    @task
    def ensure_schema() -> None:
        ddl = (settings.SQL_DIR / "ddl.sql").read_text(encoding="utf-8")
        with closing(dwh_connection()) as conn, conn, conn.cursor() as cur:
            cur.execute(ddl)
        log.info("Схемы meta/raw/ods/dds и таблицы на месте")

    @task
    def extract_to_landing() -> dict:
        ctx = get_current_context()
        params, logical_date = ctx["params"], ctx["logical_date"]

        if params["source"] == "file":
            batch = batches.file_batch(params["batch_file"], logical_date)
            log.info("Вход — зафиксированный файл %s (sha256 %s)", batch.source_ref, batch.file_sha256)
        else:
            batch = batches.api_batch(logical_date)
            path = Path(batch.landing_path)
            if path.exists() and not params["force_refetch"]:
                log.info("Landing-файл %s уже есть — повтор пакета на том же входе, API не вызываем", path)
                batch.api_count = sum(1 for _ in landing.read_jsonl_gz(path))
            else:
                records, api_count = extract.fetch_snapshot(extract.GbifClient(), settings.slice_params())
                landing.write_jsonl_gz(records, path)
                batch.api_count = api_count
                log.info("Срез GBIF сохранён: %s (%d записей)", path, len(records))
            batch.file_sha256 = landing.file_sha256(path)

        with closing(dwh_connection()) as conn, conn:
            runs = batches.register(conn, batch, ctx["run_id"])
        log.info("Пакет %s (срез на %s): запуск №%d%s", batch.batch_id, batch.batch_ts, runs,
                 " — ПОВТОР" if runs > 1 else "")
        return batch.to_dict()

    @task
    def load_raw(batch: dict) -> dict:
        records = landing.read_jsonl_gz(Path(batch["landing_path"]))
        with closing(dwh_connection()) as conn, conn:
            stats = raw.load_batch(conn, batch["batch_id"], records)
            batches.update(conn, batch["batch_id"], status="raw_loaded",
                           raw_rows=stats["raw_rows"], raw_duplicates=stats["raw_duplicates"])
        log.info("raw.gbif_occurrence: пакет %s — %s", batch["batch_id"], stats)
        return stats

    @task
    def dq_batch(batch: dict, raw_stats: dict) -> None:
        ctx = get_current_context()
        params = {"batch_id": batch["batch_id"], "batch_ts": batch["batch_ts"],
                  "max_shrink_pct": ctx["params"]["max_shrink_pct"], "merge_applied": False}
        with closing(dwh_connection()) as conn, conn:
            results = dq.run_checks(conn, dq.BATCH_CHECKS, "batch", params, ctx["run_id"])
        failed = dq.critical_failures(results)
        if failed:
            # AirflowFailException: задача сразу failed, без повторов — данные не исправятся сами
            raise AirflowFailException(
                "Критические проверки пакета не пройдены, пакет НЕ применён к ODS: "
                + "; ".join(f"{r['check']} ({r['details']})" for r in failed)
            )

    @task
    def merge_ods(batch: dict) -> dict:
        run_id = get_current_context()["run_id"]
        with closing(dwh_connection()) as conn, conn:
            newer = batches.latest_applied(conn, batch["batch_id"])
            if newer and newer["batch_ts"] > pendulum.parse(batch["batch_ts"]):
                # Пакет старше уже применённого: применение откатило бы ODS назад
                log.warning("Пакет %s старше применённого %s — ODS не меняем (повтор старого пакета)",
                            batch["batch_id"], newer["batch_id"])
                batches.update(conn, batch["batch_id"], status="skipped_stale")
                batches.log_run(conn, run_id, batch["batch_id"], "skipped_stale", {})
                return {"merge_applied": False}
            stats = ods.merge_batch(conn, batch["batch_id"], batch["batch_ts"],
                                    settings.SQL_DIR / "ods_merge.sql")
            batches.update(conn, batch["batch_id"], status="ods_merged", ods_applied=True,
                           ods_inserted=stats["ods_inserted"], ods_updated=stats["ods_updated"],
                           ods_deleted=stats["ods_deleted"], ods_unchanged=stats["ods_unchanged"],
                           ods_quarantined=stats["ods_quarantined"])
            batches.log_run(conn, run_id, batch["batch_id"], "applied", stats)
        log.info("ODS: вставлено %(ods_inserted)d, изменено %(ods_updated)d, удалено %(ods_deleted)d, "
                 "без изменений %(ods_unchanged)d, в карантин %(ods_quarantined)d", stats)
        return {**stats, "merge_applied": True}

    @task
    def dq_ods(batch: dict, merge_stats: dict) -> None:
        ctx = get_current_context()
        params = {"batch_id": batch["batch_id"], "batch_ts": batch["batch_ts"],
                  "max_shrink_pct": ctx["params"]["max_shrink_pct"],
                  "merge_applied": merge_stats["merge_applied"]}
        with closing(dwh_connection()) as conn, conn:
            results = dq.run_checks(conn, dq.ODS_CHECKS, "ods", params, ctx["run_id"])
        failed = dq.critical_failures(results)
        if failed:
            raise AirflowFailException(
                "Критические проверки ODS не пройдены, dbt не запускается: "
                + "; ".join(f"{r['check']} ({r['details']})" for r in failed)
            )

    dbt_seed = BashOperator(task_id="dbt_seed", bash_command=f"{DBT} seed {DBT_ARGS}")
    dbt_snapshot = BashOperator(task_id="dbt_snapshot", bash_command=f"{DBT} snapshot {DBT_ARGS}")
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run {DBT_ARGS}")
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test {DBT_ARGS}")

    @task
    def finalize_batch(batch: dict) -> None:
        with closing(dwh_connection()) as conn, conn:
            batches.finish(conn, batch["batch_id"], "success")
        log.info("Пакет %s обработан успешно", batch["batch_id"])

    schema = ensure_schema()
    batch = extract_to_landing()
    raw_stats = load_raw(batch)
    checked = dq_batch(batch, raw_stats)
    merged = merge_ods(batch)
    ods_checked = dq_ods(batch, merged)
    done = finalize_batch(batch)

    schema >> batch
    checked >> merged
    ods_checked >> dbt_seed >> dbt_snapshot >> dbt_run >> dbt_test >> done


gbif_felidae_incremental()
