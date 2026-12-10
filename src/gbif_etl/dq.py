"""Проверки качества данных. critical -> задача Airflow падает (failed), warning -> только отчёт.

Каждая проверка — SQL, возвращающий (число нарушений, пояснение).
Результаты всех проверок пишутся в meta.dq_results.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

log = logging.getLogger(__name__)

IUCN_CATEGORIES = ("EX", "EW", "CR", "EN", "VU", "NT", "LC", "DD", "NE")
BASIS_OF_RECORD = (
    "HUMAN_OBSERVATION", "MACHINE_OBSERVATION", "OBSERVATION", "PRESERVED_SPECIMEN",
    "FOSSIL_SPECIMEN", "LIVING_SPECIMEN", "MATERIAL_SAMPLE", "MATERIAL_CITATION", "OCCURRENCE",
)


@dataclass(frozen=True)
class Check:
    name: str
    severity: str  # 'critical' | 'warning'
    sql: str
    description: str


def _in_list(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


# --- Проверки пакета ДО применения к ODS (stage = 'batch') -----------------------
BATCH_CHECKS = [
    Check(
        "batch_not_empty", "critical",
        """
        SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END, count(*)::text || ' строк в пакете'
        FROM raw.gbif_occurrence WHERE batch_id = %(batch_id)s
        """,
        "Пакет не пустой",
    ),
    Check(
        "snapshot_not_shrunk", "critical",
        """
        WITH cur AS (
            SELECT count(*) AS n FROM raw.gbif_occurrence WHERE batch_id = %(batch_id)s
        ), prev AS (
            SELECT batch_id, raw_rows FROM meta.batch_log
            WHERE ods_applied AND batch_id <> %(batch_id)s
            ORDER BY batch_ts DESC, finished_at DESC NULLS LAST LIMIT 1
        )
        SELECT
            CASE WHEN prev.raw_rows IS NULL THEN 0
                 WHEN cur.n < prev.raw_rows * (100 - %(max_shrink_pct)s) / 100.0
                 THEN prev.raw_rows - cur.n
                 ELSE 0 END,
            'в пакете ' || cur.n || ', в прошлом применённом ('
                || COALESCE(prev.batch_id, '—') || ') ' || COALESCE(prev.raw_rows::text, '—')
                || ', допустимое сокращение ' || %(max_shrink_pct)s || ' проц.'
        FROM cur LEFT JOIN prev ON true
        """,
        "Срез не сократился резко: иначе неполный пакет вызвал бы массовые ложные удаления",
    ),
    Check(
        "quarantine_share_max_10pct", "critical",
        """
        SELECT
            CASE WHEN count(*) FILTER (WHERE dq_reason IS NOT NULL) > 0.10 * count(*)
                 THEN count(*) FILTER (WHERE dq_reason IS NOT NULL) ELSE 0 END,
            count(*) FILTER (WHERE dq_reason IS NOT NULL)::text || ' из ' || count(*)::text
                || ' записей не проходят обязательные правила'
        FROM ods.v_raw_typed WHERE batch_id = %(batch_id)s
        """,
        "Доля записей для карантина не больше 10%",
    ),
    Check(
        "quarantined_records", "warning",
        """
        SELECT count(*), COALESCE(string_agg(DISTINCT dq_reason, ', '), 'нет')
        FROM ods.v_raw_typed WHERE batch_id = %(batch_id)s AND dq_reason IS NOT NULL
        """,
        "Сколько записей пакета уйдёт в карантин и по каким причинам",
    ),
]

# --- Проверки ODS ПОСЛЕ применения пакета (stage = 'ods') -------------------------
ODS_CHECKS = [
    Check(
        "ods_pk_unique", "critical",
        "SELECT count(*) - count(DISTINCT occurrence_id), 'дублей occurrence_id' FROM ods.occurrence",
        "unique: occurrence_id уникален",
    ),
    Check(
        "ods_required_not_null", "critical",
        """
        SELECT count(*), 'строк с NULL в обязательных полях' FROM ods.occurrence
        WHERE occurrence_id IS NULL OR scientific_name IS NULL OR latitude IS NULL
           OR longitude IS NULL OR record_hash IS NULL OR changed_at IS NULL
        """,
        "not_null: обязательные поля заполнены",
    ),
    Check(
        "ods_coordinates_in_range", "critical",
        """
        SELECT count(*), 'строк с координатами вне диапазона' FROM ods.occurrence
        WHERE latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180
        """,
        "Диапазон: широта [-90, 90], долгота [-180, 180]",
    ),
    Check(
        "ods_iucn_category_allowed", "critical",
        f"""
        SELECT count(*), COALESCE(string_agg(DISTINCT iucn_category, ', '), 'нет недопустимых')
        FROM ods.occurrence
        WHERE iucn_category IS NOT NULL AND iucn_category NOT IN ({_in_list(IUCN_CATEGORIES)})
        """,
        "Допустимые значения: категория Красной книги МСОП",
    ),
    Check(
        "ods_batch_applied_completely", "critical",
        """
        SELECT count(*), 'годных записей пакета без актуальной строки в ODS'
        FROM ods.v_raw_typed v
        LEFT JOIN ods.occurrence o ON o.occurrence_id = v.occurrence_id
        WHERE v.batch_id = %(batch_id)s AND v.dq_reason IS NULL
          AND %(merge_applied)s
          AND (o.occurrence_id IS NULL OR o.is_deleted OR o.record_hash <> v.record_hash)
        """,
        "Сверка: каждая годная запись пакета есть в ODS с тем же хешем",
    ),
    Check(
        "ods_basis_of_record_known", "warning",
        f"""
        SELECT count(*), COALESCE(string_agg(DISTINCT basis_of_record, ', '), 'все известны')
        FROM ods.occurrence
        WHERE basis_of_record IS NOT NULL AND basis_of_record NOT IN ({_in_list(BASIS_OF_RECORD)})
        """,
        "Допустимые значения basis_of_record (справочник GBIF)",
    ),
    Check(
        "ods_outside_russia_bbox", "warning",
        """
        SELECT count(*), 'активных записей вне прямоугольника России (ошибки координат в источнике)'
        FROM ods.occurrence
        WHERE NOT is_deleted AND NOT (
            latitude BETWEEN 41 AND 82
            AND (longitude BETWEEN 19 AND 180 OR longitude BETWEEN -180 AND -168)
        )
        """,
        "Координаты в пределах России (country=RU, но точка может быть, например, в Боливии)",
    ),
    Check(
        "ods_event_date_not_in_future", "warning",
        """
        SELECT count(*), 'записей с датой наблюдения позже даты среза'
        FROM ods.occurrence WHERE NOT is_deleted AND event_date > %(batch_ts)s::date
        """,
        "Дата наблюдения не позже даты среза",
    ),
]


def run_checks(conn, checks: list[Check], stage: str, params: dict, run_id: str) -> list[dict]:
    """Выполняет проверки, пишет результаты в meta.dq_results, возвращает их список."""
    results = []
    with conn.cursor() as cur:
        for check in checks:
            cur.execute(check.sql, params)
            violations, details = cur.fetchone()
            passed = violations == 0
            results.append({"check": check.name, "severity": check.severity,
                            "violations": violations, "passed": passed, "details": details})
            level = logging.INFO if passed else (logging.ERROR if check.severity == "critical" else logging.WARNING)
            label = "OK  " if passed else ("FAIL" if check.severity == "critical" else "WARN")
            log.log(level, "[%s] %-30s %-8s нарушений: %-6d %s",
                    label, check.name, check.severity, violations, details)
            cur.execute(
                """
                INSERT INTO meta.dq_results (batch_id, run_id, stage, check_name, severity, violations, passed, details)
                VALUES (%(batch_id)s, %(run_id)s, %(stage)s, %(check)s, %(severity)s, %(violations)s, %(passed)s, %(details)s)
                """,
                {**results[-1], "batch_id": params["batch_id"], "run_id": run_id, "stage": stage},
            )
    return results


def critical_failures(results: list[dict]) -> list[dict]:
    return [r for r in results if r["severity"] == "critical" and not r["passed"]]
