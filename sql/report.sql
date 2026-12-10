-- Отчёт о состоянии всех слоёв. Запуск: ./scripts/report.sh
\pset pager off
\pset null '∅'

\echo '=== 1. Журнал пакетов (meta.batch_log) — прогресс инкремента ==='
SELECT batch_id, to_char(batch_ts, 'YYYY-MM-DD') AS batch_date, source, runs, status, ods_applied AS applied,
       raw_rows, ods_inserted AS ins, ods_updated AS upd, ods_deleted AS del,
       ods_unchanged AS same, ods_quarantined AS quar, left(file_sha256, 12) AS sha256
FROM meta.batch_log ORDER BY batch_ts, batch_id;

\echo ''
\echo '=== 1a. История запусков (meta.batch_runs): первый запуск и повторы рядом ==='
SELECT to_char(logged_at, 'MM-DD HH24:MI:SS') AS at, batch_id, merge_status, raw_rows,
       ods_inserted AS ins, ods_updated AS upd, ods_deleted AS del, ods_unchanged AS same,
       ods_quarantined AS quar, ods_total_rows AS ods_total, ods_active_rows AS ods_active
FROM meta.batch_runs ORDER BY logged_at;

\echo ''
\echo '=== 2. RAW: строк по пакетам (повтор пакета не удваивает строки) ==='
SELECT batch_id, count(*) AS rows, count(DISTINCT occurrence_key) AS unique_keys
FROM raw.gbif_occurrence GROUP BY batch_id ORDER BY batch_id;

\echo ''
\echo '=== 3. ODS: текущее состояние и уникальность ключа ==='
SELECT count(*)                                    AS total_rows,
       count(DISTINCT occurrence_id)               AS unique_keys,
       count(*) - count(DISTINCT occurrence_id)    AS duplicate_keys,
       count(*) FILTER (WHERE NOT is_deleted)      AS active,
       count(*) FILTER (WHERE is_deleted)          AS soft_deleted,
       count(*) FILTER (WHERE is_domestic AND NOT is_deleted) AS active_domestic_cats
FROM ods.occurrence;

\echo ''
\echo '=== 4. ODS-карантин по пакетам и причинам ==='
SELECT batch_id, reason, count(*) AS records
FROM ods.occurrence_quarantine GROUP BY batch_id, reason ORDER BY batch_id, reason;

\echo ''
\echo '=== 5. DDS (dbt): строк в моделях ==='
SELECT 'dds.fct_occurrence'   AS object, count(*) AS rows, count(*) - count(DISTINCT occurrence_id) AS duplicate_keys FROM dds.fct_occurrence
UNION ALL
SELECT 'dds.dim_taxon',          count(*), count(*) - count(DISTINCT taxon_id) FROM dds.dim_taxon
UNION ALL
SELECT 'dds.occurrence_scd2 (все версии)', count(*), NULL FROM dds.occurrence_scd2
UNION ALL
SELECT 'dds.occurrence_scd2 (актуальные)', count(*), count(*) - count(DISTINCT occurrence_id)
FROM dds.occurrence_scd2 WHERE dbt_valid_to IS NULL;

\echo ''
\echo '=== 6. SCD2: наблюдения с несколькими версиями (изменения и удаления) ==='
SELECT occurrence_id, species, state_province, is_deleted,
       to_char(valid_from, 'YYYY-MM-DD') AS valid_from,
       CASE WHEN is_current THEN 'актуальная' ELSE to_char(valid_to, 'YYYY-MM-DD') END AS valid_to
FROM dds.occurrence_history
WHERE occurrence_id IN (
    SELECT occurrence_id FROM dds.occurrence_scd2 GROUP BY occurrence_id HAVING count(*) > 1
)
ORDER BY occurrence_id, valid_from
LIMIT 30;

\echo ''
\echo '=== 7. Проверки качества последнего запуска каждого пакета (meta.dq_results) ==='
SELECT d.batch_id, d.stage, d.check_name, d.severity, d.violations,
       CASE WHEN d.passed THEN 'OK' WHEN d.severity = 'warning' THEN 'WARN' ELSE 'FAIL' END AS result,
       left(d.details, 70) AS details
FROM meta.dq_results d
JOIN (SELECT batch_id, max(run_id) AS run_id FROM meta.dq_results GROUP BY batch_id) last
  ON last.batch_id = d.batch_id AND last.run_id = d.run_id
ORDER BY d.batch_id, d.id;
