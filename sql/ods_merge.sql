-- =====================================================================
-- Инкрементальное применение пакета raw -> ods.
-- Параметры: %(batch_id)s, %(batch_ts)s. Выполняется задачей merge_ods
-- в ОДНОЙ транзакции, шаг за шагом (разделитель "-- @step <имя>"),
-- по каждому шагу пишется число затронутых строк.
--
-- Пакет — полный срез источника, поэтому изменения выделяются сравнением:
--   новый ключ                         -> INSERT
--   ключ есть, хеш отличается          -> UPDATE (+ changed_at = batch_ts)
--   ключ был удалён и снова появился   -> UPDATE (восстановление)
--   ключ есть, хеш тот же              -> без изменения бизнес-полей
--   ключа нет в пакете                 -> мягкое удаление (is_deleted = true)
--   запись не прошла правила           -> карантин; в ODS остаётся прежняя версия
-- =====================================================================

-- @step quarantine_reset
DELETE FROM ods.occurrence_quarantine
WHERE batch_id = %(batch_id)s;

-- @step quarantine_insert
INSERT INTO ods.occurrence_quarantine (batch_id, occurrence_id, reason, payload)
SELECT batch_id, occurrence_id, dq_reason, payload
FROM ods.v_raw_typed
WHERE batch_id = %(batch_id)s
  AND dq_reason IS NOT NULL;

-- @step insert_new
INSERT INTO ods.occurrence (
    occurrence_id, species, scientific_name, genus, taxon_rank, iucn_category, is_domestic,
    basis_of_record, event_date, event_datetime_local, event_date_raw,
    latitude, longitude, coordinate_uncertainty_m, country_code, state_province,
    institution_code, dataset_key, dataset_name, license, issues, media_count, last_interpreted,
    record_hash, is_deleted, first_batch_id, last_batch_id, changed_at, updated_at
)
SELECT
    v.occurrence_id, v.species, v.scientific_name, v.genus, v.taxon_rank, v.iucn_category, v.is_domestic,
    v.basis_of_record, v.event_date, v.event_datetime_local, v.event_date_raw,
    v.latitude, v.longitude, v.coordinate_uncertainty_m, v.country_code, v.state_province,
    v.institution_code, v.dataset_key, v.dataset_name, v.license, v.issues, v.media_count, v.last_interpreted,
    v.record_hash, false, %(batch_id)s, %(batch_id)s, %(batch_ts)s::timestamptz, now()
FROM ods.v_raw_typed v
WHERE v.batch_id = %(batch_id)s
  AND v.dq_reason IS NULL
  AND NOT EXISTS (SELECT 1 FROM ods.occurrence o WHERE o.occurrence_id = v.occurrence_id);

-- @step update_changed
UPDATE ods.occurrence o SET
    species                  = v.species,
    scientific_name          = v.scientific_name,
    genus                    = v.genus,
    taxon_rank               = v.taxon_rank,
    iucn_category            = v.iucn_category,
    is_domestic              = v.is_domestic,
    basis_of_record          = v.basis_of_record,
    event_date               = v.event_date,
    event_datetime_local     = v.event_datetime_local,
    event_date_raw           = v.event_date_raw,
    latitude                 = v.latitude,
    longitude                = v.longitude,
    coordinate_uncertainty_m = v.coordinate_uncertainty_m,
    country_code             = v.country_code,
    state_province           = v.state_province,
    institution_code         = v.institution_code,
    dataset_key              = v.dataset_key,
    dataset_name             = v.dataset_name,
    license                  = v.license,
    issues                   = v.issues,
    media_count              = v.media_count,
    last_interpreted         = v.last_interpreted,
    record_hash              = v.record_hash,
    is_deleted               = false,
    deleted_batch_id         = NULL,
    last_batch_id            = %(batch_id)s,
    changed_at               = %(batch_ts)s::timestamptz,
    updated_at               = now()
FROM ods.v_raw_typed v
WHERE v.batch_id = %(batch_id)s
  AND v.dq_reason IS NULL
  AND o.occurrence_id = v.occurrence_id
  AND (o.record_hash <> v.record_hash OR o.is_deleted);

-- Бизнес-поля не изменились: обновляем только технические поля,
-- changed_at не трогаем — для SCD2 это НЕ новая версия.
-- @step refresh_unchanged
UPDATE ods.occurrence o SET
    issues           = v.issues,
    media_count      = v.media_count,
    last_interpreted = v.last_interpreted,
    event_date_raw   = v.event_date_raw,
    dataset_name     = v.dataset_name,
    last_batch_id    = %(batch_id)s,
    updated_at       = now()
FROM ods.v_raw_typed v
WHERE v.batch_id = %(batch_id)s
  AND v.dq_reason IS NULL
  AND o.occurrence_id = v.occurrence_id
  AND o.record_hash = v.record_hash
  AND NOT o.is_deleted
  AND o.last_batch_id IS DISTINCT FROM %(batch_id)s;

-- Пакет — полный срез: ключа нет в пакете => запись удалена в источнике.
-- Ключи из карантина в пакете ЕСТЬ, поэтому они не удаляются.
-- @step soft_delete
UPDATE ods.occurrence o SET
    is_deleted       = true,
    deleted_batch_id = %(batch_id)s,
    last_batch_id    = %(batch_id)s,
    changed_at       = %(batch_ts)s::timestamptz,
    updated_at       = now()
WHERE NOT o.is_deleted
  AND NOT EXISTS (
      SELECT 1 FROM raw.gbif_occurrence r
      WHERE r.batch_id = %(batch_id)s
        AND r.occurrence_key = o.occurrence_id
  );
