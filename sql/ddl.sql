-- =====================================================================
-- Структура хранилища. Идемпотентно: выполняется задачей ensure_schema
-- в начале каждого запуска DAG (CREATE ... IF NOT EXISTS).
--
--   meta  — служебный слой: журнал пакетов (прогресс инкремента), результаты проверок
--   raw   — исходные пакеты как есть (JSONB), накапливаются
--   ods   — очищенное типизированное текущее состояние + карантин
--   dds   — создаёт dbt: модели детального слоя и SCD2-история
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;

-- ---------------------------------------------------------------------
-- Вспомогательные функции «безопасного» приведения типов:
-- вместо ошибки на кривом значении возвращают NULL.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ods.try_date(p_year int, p_month int, p_day int)
RETURNS date LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF p_year IS NULL OR p_month IS NULL OR p_day IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN make_date(p_year, p_month, p_day);
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- '2024-04-08T10:23', '2024-04-01', '2019-06-01/2019-06-30' -> дата начала
CREATE OR REPLACE FUNCTION ods.try_date_text(p text)
RETURNS date LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF p IS NULL OR p !~ '^\d{4}-\d{2}-\d{2}' THEN
        RETURN NULL;
    END IF;
    RETURN left(p, 10)::date;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- Местное время наблюдения, только если в eventDate оно есть:
-- '2024-04-08T10:23' -> 2024-04-08 10:23:00; '2024-04-01' -> NULL
CREATE OR REPLACE FUNCTION ods.try_local_ts(p text)
RETURNS timestamp LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    m text;
BEGIN
    m := substring(p from '^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?)');
    IF m IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN replace(m, 'T', ' ')::timestamp;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION ods.try_tstz(p text)
RETURNS timestamptz LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN p::timestamptz;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- 'http://creativecommons.org/licenses/by-nc/4.0/legalcode' -> 'CC-BY-NC-4.0'
-- 'http://creativecommons.org/publicdomain/zero/1.0/legalcode' -> 'CC0-1.0'
-- 'CC_BY_4_0' -> 'CC-BY-4.0'
CREATE OR REPLACE FUNCTION ods.norm_license(p text)
RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    t text := lower(btrim(p));
    m text[];
BEGIN
    IF t IS NULL OR t = '' THEN
        RETURN NULL;
    END IF;
    IF t LIKE '%publicdomain/zero%' OR t LIKE 'cc0%' THEN
        RETURN 'CC0-1.0';
    END IF;
    m := regexp_match(t, 'licenses/([a-z-]+)/(\d\.\d)');
    IF m IS NOT NULL THEN
        RETURN 'CC-' || upper(m[1]) || '-' || m[2];
    END IF;
    IF t LIKE 'cc\_by%' THEN
        RETURN replace(regexp_replace(upper(t), '_(\d)_(\d)$', '-\1.\2'), '_', '-');
    END IF;
    RETURN btrim(p);
END $$;

-- ---------------------------------------------------------------------
-- META: журнал пакетов = хранение прогресса инкремента
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS meta.batch_log (
    batch_id         text        PRIMARY KEY,          -- 'demo-2026-12-01', 'api-2026-12-09'
    batch_ts         timestamptz NOT NULL,             -- момент среза источника (граница истории SCD2)
    source           text        NOT NULL,             -- 'file' | 'api'
    source_ref       text        NOT NULL,             -- путь к файлу или URL с параметрами
    landing_path     text,                             -- где лежит зафиксированный вход
    file_sha256      text,                             -- контрольная сумма входа
    slice            text,                             -- параметры среза GBIF
    api_count        integer,                          -- сколько записей заявил API
    raw_rows         integer,
    raw_duplicates   integer,
    ods_inserted     integer,
    ods_updated      integer,
    ods_deleted      integer,
    ods_unchanged    integer,
    ods_quarantined  integer,
    ods_applied      boolean     NOT NULL DEFAULT false,  -- изменения пакета применены к ODS
    status           text        NOT NULL,
    runs             integer     NOT NULL DEFAULT 1,      -- сколько раз запускался пакет
    last_run_id      text,
    started_at       timestamptz,
    finished_at      timestamptz
);

-- История запусков: по строке на каждое применение пакета (в т.ч. повторы),
-- чтобы видеть результат первого и повторного запуска рядом.
CREATE TABLE IF NOT EXISTS meta.batch_runs (
    run_id           text        PRIMARY KEY,         -- run_id Airflow
    batch_id         text        NOT NULL,
    merge_status     text        NOT NULL,            -- 'applied' | 'skipped_stale'
    raw_rows         integer,
    ods_inserted     integer,
    ods_updated      integer,
    ods_deleted      integer,
    ods_unchanged    integer,
    ods_quarantined  integer,
    ods_total_rows   integer,                         -- строк в ODS после запуска
    ods_active_rows  integer,
    logged_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    id          bigserial   PRIMARY KEY,
    batch_id    text        NOT NULL,
    run_id      text,
    stage       text        NOT NULL,      -- 'batch' (до применения) | 'ods' (после)
    check_name  text        NOT NULL,
    severity    text        NOT NULL,      -- 'critical' -> задача failed | 'warning' -> только отчёт
    violations  bigint      NOT NULL,
    passed      boolean     NOT NULL,
    details     text,
    checked_at  timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- RAW: исходные записи пакета как есть (JSONB). Гранулярность: запись × пакет.
-- Пакеты накапливаются; повторная загрузка пакета заменяет только его строки.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.gbif_occurrence (
    batch_id        text        NOT NULL,
    occurrence_key  bigint      NOT NULL,     -- GBIF key
    payload         jsonb       NOT NULL,     -- запись GBIF (без персональных полей)
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, occurrence_key)
);

-- ---------------------------------------------------------------------
-- ODS: текущее состояние каждой записи GBIF. Гранулярность: 1 строка = 1 occurrence_id.
-- Обновляется инкрементально (см. sql/ods_merge.sql).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ods.occurrence (
    occurrence_id             bigint           PRIMARY KEY,
    species                   text,
    scientific_name           text             NOT NULL,
    genus                     text,
    taxon_rank                text,
    iucn_category             text,
    is_domestic               boolean          NOT NULL,
    basis_of_record           text,
    event_date                date,
    event_datetime_local      timestamp,
    event_date_raw            text,
    latitude                  double precision NOT NULL,
    longitude                 double precision NOT NULL,
    coordinate_uncertainty_m  double precision,
    country_code              text,
    state_province            text,
    institution_code          text,
    dataset_key               uuid,
    dataset_name              text,
    license                   text,
    issues                    text[]           NOT NULL DEFAULT '{}',
    media_count               integer          NOT NULL DEFAULT 0,
    last_interpreted          timestamptz,
    -- технические поля инкремента
    record_hash               text             NOT NULL,   -- md5 отслеживаемых бизнес-полей
    is_deleted                boolean          NOT NULL DEFAULT false,
    first_batch_id            text             NOT NULL,
    last_batch_id             text             NOT NULL,
    deleted_batch_id          text,
    changed_at                timestamptz      NOT NULL,   -- batch_ts последнего изменения (вставка/изменение/удаление)
    updated_at                timestamptz      NOT NULL DEFAULT now(),
    CONSTRAINT chk_ods_latitude  CHECK (latitude  BETWEEN -90  AND 90),
    CONSTRAINT chk_ods_longitude CHECK (longitude BETWEEN -180 AND 180)
);

CREATE INDEX IF NOT EXISTS idx_ods_occurrence_changed_at ON ods.occurrence (changed_at);

-- Карантин: записи пакета, не прошедшие обязательные правила. В ODS не попадают.
CREATE TABLE IF NOT EXISTS ods.occurrence_quarantine (
    batch_id        text        NOT NULL,
    occurrence_id   bigint      NOT NULL,
    reason          text        NOT NULL,
    payload         jsonb       NOT NULL,
    quarantined_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, occurrence_id)
);

-- ---------------------------------------------------------------------
-- Типизация raw -> ods в одном месте: представление поверх raw.
-- record_hash — хеш отслеживаемых бизнес-полей (без технических:
-- lastInterpreted, issues, media — GBIF меняет их при каждой переобработке).
-- dq_reason — причина отправки в карантин (NULL = запись годная).
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS ods.v_raw_typed;
CREATE VIEW ods.v_raw_typed AS
SELECT
    r.batch_id,
    r.occurrence_key AS occurrence_id,
    r.payload,
    t.*,
    md5(row(
        t.species, t.scientific_name, t.genus, t.taxon_rank, t.iucn_category,
        t.basis_of_record, t.event_date, t.event_datetime_local,
        t.latitude, t.longitude, t.coordinate_uncertainty_m,
        t.country_code, t.state_province, t.institution_code, t.dataset_key, t.license
    )::text) AS record_hash,
    CASE
        WHEN t.scientific_name IS NULL                      THEN 'missing_scientific_name'
        WHEN t.latitude IS NULL OR t.longitude IS NULL      THEN 'missing_coordinates'
        WHEN t.latitude  NOT BETWEEN -90  AND 90
          OR t.longitude NOT BETWEEN -180 AND 180          THEN 'coordinates_out_of_range'
        WHEN t.latitude = 0 AND t.longitude = 0             THEN 'zero_coordinates'
    END AS dq_reason
FROM raw.gbif_occurrence r
CROSS JOIN LATERAL (
    SELECT
        NULLIF(btrim(r.payload->>'species'), '')              AS species,
        NULLIF(btrim(r.payload->>'scientificName'), '')       AS scientific_name,
        NULLIF(btrim(r.payload->>'genus'), '')                AS genus,
        NULLIF(btrim(r.payload->>'taxonRank'), '')            AS taxon_rank,
        NULLIF(btrim(r.payload->>'iucnRedListCategory'), '')  AS iucn_category,
        COALESCE(NULLIF(btrim(r.payload->>'species'), '') = 'Felis catus', false) AS is_domestic,
        NULLIF(btrim(r.payload->>'basisOfRecord'), '')        AS basis_of_record,
        COALESCE(
            ods.try_date(
                CASE WHEN jsonb_typeof(r.payload->'year')  = 'number' THEN (r.payload->>'year')::numeric::int  END,
                CASE WHEN jsonb_typeof(r.payload->'month') = 'number' THEN (r.payload->>'month')::numeric::int END,
                CASE WHEN jsonb_typeof(r.payload->'day')   = 'number' THEN (r.payload->>'day')::numeric::int   END),
            ods.try_date_text(r.payload->>'eventDate')
        )                                                     AS event_date,
        ods.try_local_ts(r.payload->>'eventDate')             AS event_datetime_local,
        NULLIF(btrim(r.payload->>'eventDate'), '')            AS event_date_raw,
        CASE WHEN jsonb_typeof(r.payload->'decimalLatitude')  = 'number'
             THEN (r.payload->>'decimalLatitude')::double precision END  AS latitude,
        CASE WHEN jsonb_typeof(r.payload->'decimalLongitude') = 'number'
             THEN (r.payload->>'decimalLongitude')::double precision END AS longitude,
        CASE WHEN jsonb_typeof(r.payload->'coordinateUncertaintyInMeters') = 'number'
             THEN (r.payload->>'coordinateUncertaintyInMeters')::double precision END AS coordinate_uncertainty_m,
        NULLIF(btrim(r.payload->>'countryCode'), '')          AS country_code,
        NULLIF(btrim(r.payload->>'stateProvince'), '')        AS state_province,
        NULLIF(btrim(r.payload->>'institutionCode'), '')      AS institution_code,
        CASE WHEN r.payload->>'datasetKey' ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
             THEN (r.payload->>'datasetKey')::uuid END        AS dataset_key,
        COALESCE(NULLIF(btrim(r.payload->>'datasetName'), ''),
                 NULLIF(btrim(r.payload->>'datasetTitle'), '')) AS dataset_name,
        ods.norm_license(r.payload->>'license')               AS license,
        CASE WHEN jsonb_typeof(r.payload->'issues') = 'array'
             THEN ARRAY(SELECT jsonb_array_elements_text(r.payload->'issues'))
             ELSE '{}'::text[] END                            AS issues,
        CASE WHEN jsonb_typeof(r.payload->'media') = 'array'
             THEN jsonb_array_length(r.payload->'media') ELSE 0 END AS media_count,
        ods.try_tstz(r.payload->>'lastInterpreted')           AS last_interpreted
) t;
