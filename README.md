# ДЗ-2. Хранилище и оркестрация в Apache Airflow: GBIF «Кошачьи России»

Пайплайн из ДЗ-1 перенесён в **Apache Airflow** и разложен на 11 задач. Данные проходят слои `raw → ods → dds`. Загрузка **инкрементальная**: в ODS применяются только новые, изменённые и удалённые записи. Повтор пакета ничего не дублирует. Детальный слой и **SCD2-история** строятся через **dbt**, который вызывается из DAG. Проверки качества валят задачу при критическом нарушении, плохие записи уходят в карантин.

| Критерий | Что сделано | Где смотреть |
|---|---|---|
| DAG и декомпозиция | 11 задач с явными зависимостями: получение данных отдельно, каждый переход между слоями отдельно | [`dags/gbif_felidae_dag.py`](dags/gbif_felidae_dag.py), [раздел 4](#4-dag) |
| Проектирование слоёв | `meta`, `raw`, `ods` (+ карантин), `dds`: назначение, поля, ключи, гранулярность, правила обновления, схема | [раздел 3](#3-слои-хранилища) |
| Перенос между слоями | API/файл → landing → raw (JSONB) → ods (SQL внутри БД) → dds (dbt), всё под Airflow | [`sql/`](sql), [`src/gbif_etl/`](src/gbif_etl), [`dbt/`](dbt) |
| Способ загрузки | **Инкремент** (сравнение ключей и хешей полных срезов), 2 разных пакета + повтор | [раздел 5](#5-инкрементальная-загрузка) |
| Повторный запуск | Повтор пакета: 0 изменений, число строк не меняется, вход зафиксирован (файл + sha256) | [раздел 6](#6-повторный-запуск) |
| Воспроизводимость | Docker Compose с Airflow, секреты в `.env`, Connection через переменную окружения | [раздел 10](#10-как-запустить) |
| Проверки качества | 12 проверок (critical/warning), карантин, «битый» пакет валит задачу | [раздел 7](#7-проверки-качества) |
| Доп.: SCD2 | dbt snapshot `occurrence_scd2`: версии, интервалы, `is_current`, удаления | [раздел 9](#9-scd2) |
| Доп.: dbt | 4 модели + seed + snapshot, `source`/`ref`, view/table/incremental, тесты, запуск из DAG | [раздел 8](#8-dbt) |

---

## 1. Связь с ДЗ-1 и что изменилось

ДЗ-1: [github.com/LeonidVM/hw-1](https://github.com/LeonidVM/hw-1). Там Jupyter Notebook один раз выгружал GBIF (Felidae, Россия) в одну таблицу PostgreSQL.

| | ДЗ-1 | ДЗ-2 |
|---|---|---|
| Оркестрация | Jupyter Notebook | **Airflow 2.10** (DAG из 11 задач) |
| Хранилище | одна таблица `raw.gbif_felidae_occurrences` | слои `meta` / `raw` / `ods` / `dds` |
| Загрузка | разовая, upsert всей выгрузки | **инкремент**: применяются только изменения, удаления, карантин |
| Вход | каждый раз живой API | **зафиксированные пакеты**: файл + sha256, повтор читает тот же вход |
| Преобразования | pandas в ноутбуке | SQL внутри Postgres + dbt |
| Качество | — | 12 автоматических проверок, карантин |
| История | — | SCD2 (dbt snapshot) |

Источник тот же (GBIF), но изменились **поля**. Персональные поля GBIF (`recordedBy`, авторы фото) больше не сохраняются: пакеты с данными лежат в публичном репозитории.

**Почему Airflow 2.10, а не 3.x:** это последняя ветка 2.x с официальным образом и проверенным `docker-compose`, и по ней больше всего документации. Для учебного стенда на ноутбуке это самый предсказуемый вариант.

---

## 2. Источник данных

| | |
|---|---|
| **API** | [GBIF Occurrence Search API](https://techdocs.gbif.org/en/openapi/v1/occurrence) `GET https://api.gbif.org/v1/occurrence/search` |
| **Срез** | `taxonKey=9703` (семейство Felidae) & `country=RU` & `hasCoordinate=true` & `occurrenceStatus=PRESENT` |
| **Объём** | **5 219 наблюдений** (срез 10.12.2026), 18 страниц по 300; 19 таксонов, 74% записей — домашняя кошка |
| **Ключ** | `key` — уникальный id наблюдения в GBIF |
| **Фиксированный вход для проверки** | 3 пакета в [`sample_data/`](sample_data) + [`demo_manifest.json`](sample_data/demo_manifest.json) |

Каждая запись — одно наблюдение: вид, дата, координаты, регион, датасет, лицензия. Схема полей и пример записи есть в [README ДЗ-1](https://github.com/LeonidVM/hw-1#2-схема-данных-источника). В landing/raw сохраняются 29 полей из ~160 ([список](src/gbif_etl/extract.py)).

### Почему инкремент по хешам, а не по дате изменения

У GBIF есть фильтр `lastInterpreted`, но он бесполезен как граница отбора. GBIF регулярно переобрабатывает всю базу: **за 1–9 декабря 2026 года были переобработаны 4 794 из 5 219 записей среза**, хотя по сути почти ничего не изменилось. Поля «дата изменения записи в источнике» в поиске нет. Поэтому каждый пакет — это **полный срез**, а изменения выделяются **сравнением ключей и хешей бизнес-полей** с текущим состоянием ODS. Задание прямо допускает такой вариант.

### Демонстрационные пакеты

Живой GBIF за несколько дней почти не меняется, а показать нужно новые, изменённые, удалённые и плохие записи. Поэтому [`sample_data/make_demo_batches.py`](sample_data/make_demo_batches.py) берёт **одну реальную страницу GBIF (300 записей)** и детерминированно строит из неё 3 пакета. Каждая правка с ключами записана в [`demo_manifest.json`](sample_data/demo_manifest.json).

| Пакет | Записей | Что в нём |
|---|---:|---|
| `demo-2026-12-01` | 285 | «начальное состояние»: нет 15 самых новых записей; у 2 записей вид «Felis silvestris» (позже переопределён), у 2 нет региона |
| `demo-2026-12-08` | 297 | «через неделю»: +15 опоздавших записей, 4 записи изменились (вид, регион), 3 удалены в источнике, 2 испорчены (широта 123.4; нет научного названия) |
| `demo-2026-12-15-broken` | 20 | «сломанная выгрузка»: только 20 записей — проверка качества должна уронить задачу |

---

## 3. Слои хранилища

Все слои живут в одной БД `dwh` (PostgreSQL 16), в разных схемах. DDL: [`sql/ddl.sql`](sql/ddl.sql), выполняется задачей `ensure_schema` идемпотентно.

```mermaid
flowchart LR
    API["GBIF API<br/>полный срез"] -->|source=api| LAND["landing<br/>data/landing/api-YYYY-MM-DD.jsonl.gz"]
    FILE["sample_data/<br/>demo-*.jsonl.gz"] -->|source=file| LAND2["зафиксированный файл<br/>+ sha256"]
    LAND --> RAW
    LAND2 --> RAW
    subgraph DWH["PostgreSQL dwh"]
        RAW[("raw.gbif_occurrence<br/>JSONB, запись × пакет<br/>накопление пакетов")]
        V["ods.v_raw_typed<br/>типизация + хеш + причина карантина"]
        ODS[("ods.occurrence<br/>текущее состояние<br/>инкремент: insert / update / soft delete")]
        Q[("ods.occurrence_quarantine<br/>плохие записи пакета")]
        DDS[("dds: stg_ods__occurrence, dim_taxon,<br/>fct_occurrence, region_map,<br/>occurrence_scd2, occurrence_history")]
        META[("meta.batch_log / batch_runs / dq_results<br/>прогресс и проверки")]
        RAW --> V --> ODS
        V --> Q
        ODS -->|dbt| DDS
    end
```

### `meta` — служебный слой (прогресс инкремента и качество)

| Таблица | Гранулярность | Ключ | Назначение и обновление |
|---|---|---|---|
| `meta.batch_log` | 1 строка = 1 пакет | `batch_id` | Журнал пакетов и **водяной знак**: `batch_ts`, статус, `ods_applied`, sha256 входа, `runs` (сколько раз запускался), счётчики последнего запуска. Upsert по `batch_id` |
| `meta.batch_runs` | 1 строка = 1 запуск | `run_id` | Результат **каждого** запуска (первый и повторы рядом): вставлено/изменено/удалено, строк в ODS после запуска. Append |
| `meta.dq_results` | 1 строка = 1 проверка в запуске | `id` | Результаты всех проверок качества. Append |

### `raw` — исходные данные (STG)

`raw.gbif_occurrence` — запись GBIF **как есть**.

| Поле | Тип | |
|---|---|---|
| `batch_id` | `text` | пакет (`demo-2026-12-01`, `api-2026-12-09`) |
| `occurrence_key` | `bigint` | `key` из GBIF |
| `payload` | `jsonb` | запись целиком (29 полей) |
| `loaded_at` | `timestamptz` | время загрузки |

- **Ключ:** `(batch_id, occurrence_key)`. **Гранулярность:** запись × пакет.
- **Обновление:** пакеты **накапливаются** (история всех срезов). Повтор пакета удаляет и вставляет заново **только его** строки (`DELETE + INSERT` по `batch_id`), поэтому дублей нет. Дубли ключа внутри пакета схлопываются, остаётся последняя версия.

### `ods` — очищенные типизированные данные (текущее состояние)

Типизация описана в одном месте — в представлении `ods.v_raw_typed` поверх raw:
- `NULLIF`/`btrim` убирают пустые строки;
- дата берётся из `year/month/day`, иначе из `eventDate`;
- время берётся из `eventDate`, только если оно там есть;
- ссылка на лицензию превращается в код (`CC-BY-NC-4.0`);
- проверяется корректность UUID;
- `md5` считается по 16 отслеживаемым бизнес-полям;
- в `dq_reason` записывается причина карантина.

`ods.occurrence` — **1 строка = 1 наблюдение** (`occurrence_id` = `key`, PRIMARY KEY):

| Группа | Поля (тип) |
|---|---|
| Таксон | `species`, `scientific_name` (NOT NULL), `genus`, `taxon_rank`, `iucn_category` (`text`), `is_domestic` (`boolean`) |
| Событие | `basis_of_record` (`text`), `event_date` (`date`), `event_datetime_local` (`timestamp`), `event_date_raw` (`text`) |
| Место | `latitude`, `longitude` (`double precision`, NOT NULL, CHECK диапазона), `coordinate_uncertainty_m`, `country_code`, `state_province` |
| Источник | `institution_code`, `dataset_key` (`uuid`), `dataset_name`, `license`, `issues` (`text[]`), `media_count` (`int`), `last_interpreted` (`timestamptz`) |
| Инкремент | `record_hash` (`text`), `is_deleted` (`boolean`), `first_batch_id`, `last_batch_id`, `deleted_batch_id`, **`changed_at`** (`timestamptz` = время среза последнего изменения), `updated_at` |

**Обновление:** инкрементально, по шагам [`sql/ods_merge.sql`](sql/ods_merge.sql) в одной транзакции (см. раздел 5).

`ods.occurrence_quarantine` — записи пакета, не прошедшие обязательные правила. Ключ `(batch_id, occurrence_id)`, поля `reason`, `payload` (`jsonb`). Повтор пакета пересоздаёт только его карантин.

### `dds` — детальный слой (создаёт dbt)

| Объект | Материализация | Гранулярность / ключ | Обновление |
|---|---|---|---|
| `stg_ods__occurrence` | view | 1 строка = 1 наблюдение | всегда актуален |
| `dim_taxon` | table | 1 строка = 1 таксон, `taxon_id` = md5(имя) | пересборка (таксонов десятки) |
| `fct_occurrence` | **incremental** (delete+insert) | 1 строка = 1 наблюдение, `occurrence_id` | только строки с `changed_at` ≥ последнего загруженного |
| `region_map` | seed | 1 строка = 1 написание региона в GBIF | из CSV: 99 написаний → субъект РФ (`Moskva` / `Moscow City` / `Moskow City` и т.д.) |
| `occurrence_scd2` | **snapshot** (SCD2) | 1 строка = 1 версия наблюдения | новые версии только при изменении `changed_at` |
| `occurrence_history` | view | 1 строка = 1 версия: `valid_from`, `valid_to`, `is_current` | над snapshot |

Слой витрин (mart) не строится: это задача ДЗ-3.

---

## 4. DAG

`gbif_felidae_incremental` ([код](dags/gbif_felidae_dag.py)). Один запуск обрабатывает один пакет. `max_active_runs=1`: пакеты применяются строго по одному. Логика вынесена в [`src/gbif_etl/`](src/gbif_etl), SQL — в [`sql/`](sql).

```mermaid
flowchart LR
    A[ensure_schema] --> B[extract_to_landing] --> C[load_raw] --> D[dq_batch] --> E[merge_ods] --> F[dq_ods]
    F --> G[dbt_seed] --> H[dbt_snapshot] --> I[dbt_run] --> J[dbt_test] --> K[finalize_batch]
```

| Задача | Что делает |
|---|---|
| `ensure_schema` | создаёт/обновляет схемы, таблицы, функции, представление (идемпотентно) |
| `extract_to_landing` | **получение данных**. `file`: берёт пакет из `sample_data/`, считает sha256. `api`: выгружает срез GBIF (4 потока, ретраи на 429/5xx/сеть) в `data/landing/api-<дата>.jsonl.gz`; если файл за эту дату уже есть, API не вызывается (вход зафиксирован). Регистрирует пакет в `meta.batch_log` |
| `load_raw` | пакет → `raw.gbif_occurrence` (DELETE+INSERT по `batch_id`) |
| `dq_batch` | проверки пакета **до** применения; critical → `failed`, пакет не применяется |
| `merge_ods` | инкремент raw → ods (+ карантин); защита от применения устаревшего пакета |
| `dq_ods` | проверки ODS **после** применения; critical → `failed`, dbt не запускается |
| `dbt_seed`, `dbt_snapshot`, `dbt_run`, `dbt_test` | справочник регионов → SCD2 → модели dds → тесты dbt |
| `finalize_batch` | статус `success` в журнале |

**Параметры запуска** (Trigger DAG w/ config или `scripts/run_batch.sh`):

| Параметр | По умолчанию | |
|---|---|---|
| `source` | `file` | `file` — пакет из файла, `api` — свежий срез GBIF |
| `batch_file` | `sample_data/demo-2026-12-01.jsonl.gz` | путь к пакету для `source=file` |
| `force_refetch` | `false` | `api`: выгрузить заново, даже если landing за эту дату есть |
| `max_shrink_pct` | `50` | допустимое сокращение среза относительно прошлого пакета, % |

Повторы: `retries=2` для сетевых и прочих сбоев. Проверки качества бросают `AirflowFailException`, поэтому задача падает **сразу, без повторов**: данные сами не исправятся. `on_failure_callback` пишет в `meta.batch_log`, на какой задаче упал пакет.

---

## 5. Инкрементальная загрузка

| | |
|---|---|
| **Где реализован инкремент** | `raw → ods`: задача `merge_ods`, SQL [`sql/ods_merge.sql`](sql/ods_merge.sql). Дальше инкрементальна `dds.fct_occurrence` (dbt incremental) и SCD2-snapshot |
| **Стратегия по слоям** | raw — накопление пакетов; ods — применение изменений; dds — incremental-модель + snapshot |
| **Ключ** | `occurrence_id` (GBIF `key`) |
| **Граница отбора** | пакет = полный срез; изменения выделяются **сравнением ключей и `record_hash`** (md5 16 бизнес-полей) с текущим ODS. Технические поля (`lastInterpreted`, `issues`, `media`) в хеш не входят: GBIF меняет их при каждой переобработке |
| **Хранение прогресса** | `meta.batch_log`: какие пакеты применены (`ods_applied`), время среза `batch_ts` (водяной знак), sha256 входа, число запусков; `meta.batch_runs` — каждый запуск |
| **Время изменения** | `changed_at` = `batch_ts` пакета, в котором запись появилась, изменилась или удалилась |

**Применение изменений** (один пакет, одна транзакция):

| Ситуация | Действие в `ods.occurrence` |
|---|---|
| ключа нет в ODS | `INSERT` |
| ключ есть, `record_hash` другой | `UPDATE` бизнес-полей, `changed_at = batch_ts` |
| ключ есть, хеш тот же | бизнес-поля и `changed_at` **не меняются** (обновляются только технические поля, `last_batch_id`) |
| ключ есть в ODS, но **нет в пакете** | **мягкое удаление**: `is_deleted = true`, `deleted_batch_id`, `changed_at = batch_ts` |
| удалённая запись снова появилась | `UPDATE`: `is_deleted = false` (восстановление) |
| запись не прошла обязательные правила | в `ods.occurrence_quarantine`; в ODS **остаётся прежняя версия**, удалением это не считается |

**Обновления, опоздавшие записи, удаления:**
- **Обновления** ловятся сравнением хеша.
- **Опоздавшие записи** — наблюдения со старой датой, опубликованные в GBIF позже. Граница отбора — не дата наблюдения, а полный срез, поэтому опоздавшая запись просто окажется в следующем пакете как новая. В демо так ведут себя 15 записей.
- **Удаления** определяются отсутствием ключа в полном срезе. Защита от ложных удалений:
  1. API-выгрузка прерывается, если уникальных ключей меньше 99,5% от `count`;
  2. проверка `snapshot_not_shrunk` роняет пакет, если он резко меньше прошлого (так ведёт себя «битый» демо-пакет).

**На реальном источнике.** Пакет `api-2026-12-10` (5 219 записей) применён поверх демо-состояния:
- 4 919 новых записей вставлены;
- 3 записи, «удалённые» в демо-пакете 2, найдены в источнике и восстановлены;
- 297 записей не изменились: хеши бизнес-полей совпали.

**Порядок пакетов.** Если пакет **старше** уже применённого (например, повтор `demo-2026-12-01` после `demo-2026-12-08`), `merge_ods` его не применяет: статус `skipped_stale`. Иначе повтор старого пакета откатил бы ODS назад.

---

## 6. Повторный запуск

Вход фиксируется так:

| Источник | `batch_id` | Вход | Как подтверждается неизменность |
|---|---|---|---|
| файл | имя файла: `demo-2026-12-08` | `sample_data/demo-2026-12-08.jsonl.gz` | sha256 в `meta.batch_log` (и в `demo_manifest.json`) |
| API | `api-<дата запуска>` | `data/landing/api-2026-12-09.jsonl.gz`: при повторе в тот же день API **не вызывается**, читается сохранённый ответ | sha256 в `meta.batch_log` |

Что гарантирует отсутствие дублей:
- raw: `DELETE + INSERT` по `batch_id` и PK `(batch_id, occurrence_key)`;
- ods: PK `occurrence_id` и сравнение хешей;
- dds: `unique_key` в dbt, а snapshot не создаёт версий, если `changed_at` не изменился.

### Результат: запуски 10.12.2026

Данные взяты из `meta.batch_runs`. Полный вывод — в [`evidence/report_final.txt`](evidence/report_final.txt) и [`evidence/report_after_api.txt`](evidence/report_after_api.txt), лог запусков — в [`evidence/run_batch_log.txt`](evidence/run_batch_log.txt).

| # | run_id (Airflow) | Пакет | raw | вставлено | изменено | удалено | без изм. | карантин | строк в ODS | активных |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `hw2__demo-2026-12-01__20261210T200951` | `demo-2026-12-01` | 285 | 285 | 0 | 0 | 0 | 0 | 285 | 285 |
| 2 | `hw2__demo-2026-12-08__20261210T201102` | `demo-2026-12-08` | 297 | **15** | **4** | **3** | 276 | 2 | 300 | 297 |
| 3 | `hw2__demo-2026-12-08__20261210T201123` — **повтор** | `demo-2026-12-08` | 297 | **0** | **0** | **0** | 295 | 2 | **300** | **297** |
| 4 | `hw2__demo-2026-12-15-broken__20261210T201142` | `demo-2026-12-15-broken` | 20 | — | — | — | — | — | 300 | 297 |
| 5 | `hw2__api__20261210T201404` | `api-2026-12-10` (живой GBIF) | 5 219 | **4 919** | **3** | 0 | 297 | 0 | 5 219 | 5 219 |

- **Запуск 2** совпал с ожиданием из [`demo_manifest.json`](sample_data/demo_manifest.json) один в один: +15 опоздавших, 4 изменения, 3 удаления, 2 в карантин.
- **Запуск 3** (повтор того же входа, sha256 `9997364ce9cd…`) не изменил ничего:
  - в `raw` для пакета по-прежнему **297 строк, а не 594**;
  - в ODS **300 строк, 0 дублей** `occurrence_id`;
  - в SCD2 **0 новых версий** (307 версий, 300 актуальных — по одной на наблюдение);
  - в `meta.batch_log` у пакета `runs = 2`.
- **Запуск 4** — `failed` на `dq_batch` (см. раздел 7). ODS не изменился: 300 / 297 до и после.
- **Запуск 5** — реальный срез GBIF поверх демо: +4 919 новых. 3 «удалённые» в демо записи нашлись в источнике и **восстановлены** (изменено = 3). Остальные 297 не изменились.

Итог по слоям после всех запусков:

| Слой | Строк | Уникальность ключа |
|---|---:|---|
| `raw.gbif_occurrence` | 285 + 297 + 20 + 5 219 (по пакетам) | `(batch_id, key)` — без дублей |
| `ods.occurrence` | 5 219 | 0 дублей `occurrence_id` |
| `dds.fct_occurrence` | 5 219 | 0 дублей |
| `dds.dim_taxon` | 19 | 0 дублей |
| `dds.occurrence_scd2` | 5 229 версий, 5 219 актуальных | 0 наблюдений с >1 актуальной версией |

---

## 7. Проверки качества

Код: [`src/gbif_etl/dq.py`](src/gbif_etl/dq.py). Каждая проверка — SQL. Результаты пишутся в `meta.dq_results`.
- **critical** → `AirflowFailException` → задача `failed`, дальнейшие задачи не выполняются;
- **warning** → только отчёт.

| Этап | Проверка | Тип | Правило |
|---|---|---|---|
| пакет | `batch_not_empty` | critical | в пакете есть строки |
| пакет | `snapshot_not_shrunk` | critical | срез не меньше прошлого применённого более чем на `max_shrink_pct` % (иначе — массовые ложные удаления) |
| пакет | `quarantine_share_max_10pct` | critical | не больше 10% записей пакета уходит в карантин |
| пакет | `quarantined_records` | warning | сколько записей в карантин и почему |
| ODS | `ods_pk_unique` | critical | **unique**: `occurrence_id` |
| ODS | `ods_required_not_null` | critical | **not_null**: `occurrence_id`, `scientific_name`, `latitude`, `longitude`, `record_hash`, `changed_at` |
| ODS | `ods_coordinates_in_range` | critical | **диапазон**: широта [-90; 90], долгота [-180; 180] |
| ODS | `ods_iucn_category_allowed` | critical | **допустимые значения**: EX, EW, CR, EN, VU, NT, LC, DD, NE |
| ODS | `ods_batch_applied_completely` | critical | **сверка**: каждая годная запись пакета есть в ODS с тем же хешем |
| ODS | `ods_basis_of_record_known` | warning | значение из справочника GBIF |
| ODS | `ods_outside_russia_bbox` | warning | точка в пределах России (в реальных данных есть «российская» рысь с координатами в Боливии) |
| ODS | `ods_event_date_not_in_future` | warning | дата наблюдения не позже даты среза |

Ещё есть **dbt-тесты** (задача `dbt_test`): `unique`/`not_null`, `accepted_values`, `relationships` fct → dim и 2 SCD2-теста.

**Карантин** — запись пакета не попадает в ODS, если:

| Причина (`reason`) | Правило |
|---|---|
| `missing_scientific_name` | нет научного названия |
| `missing_coordinates` | нет широты или долготы |
| `coordinates_out_of_range` | широта вне [-90; 90] или долгота вне [-180; 180] |
| `zero_coordinates` | координаты (0, 0) |

Хранятся в `ods.occurrence_quarantine` (пакет, ключ, причина, исходный JSON). В демо `demo-2026-12-08` в карантин уходят 2 записи: `coordinates_out_of_range` и `missing_scientific_name`.

**Успешная проверка:** все 12 проверок по пакетам `demo-2026-12-01`, `demo-2026-12-08`, `api-2026-12-10` пройдены (critical — 0 нарушений). Предупреждения тоже срабатывают:
- `quarantined_records` = 2 в демо-пакете 2;
- `ods_outside_russia_bbox` = 1 в реальном срезе — та самая «российская» рысь с координатами в Боливии.

**Намеренное нарушение:** пакет `demo-2026-12-15-broken` (20 записей вместо 297). Цепочка:
1. `snapshot_not_shrunk` нашла **277 нарушений**: `в пакете 20, в прошлом применённом (demo-2026-12-08) 297`.
2. Задача `dq_batch` стала **failed** (`AirflowFailException`).
3. `merge_ods` и все следующие задачи получили `upstream_failed`.
4. ODS не изменился, а в `meta.batch_log` у пакета статус `failed: dq_batch`.

Скриншоты: [`evidence/04_dag_graph_dq_failed.png`](evidence/04_dag_graph_dq_failed.png), [`evidence/05_log_dq_batch_failed.png`](evidence/05_log_dq_batch_failed.png).

```
 batch_id               | stage | check_name                 | severity | violations | result
 demo-2026-12-15-broken | batch | batch_not_empty            | critical |          0 | OK
 demo-2026-12-15-broken | batch | snapshot_not_shrunk        | critical |        277 | FAIL
 demo-2026-12-15-broken | batch | quarantine_share_max_10pct | critical |          0 | OK
 demo-2026-12-15-broken | batch | quarantined_records        | warning  |          2 | WARN
```

---

## 8. dbt

Проект: [`dbt/`](dbt), dbt-core 1.9 + dbt-postgres. Ставится в отдельный venv в образе Airflow ([`Dockerfile`](Dockerfile)), подключение — из переменных окружения ([`profiles.yml`](dbt/profiles.yml)).

```mermaid
flowchart LR
    S[(source: ods.occurrence)] --> STG[stg_ods__occurrence<br/>view]
    S --> SNAP[occurrence_scd2<br/>snapshot]
    STG --> DIM[dim_taxon<br/>table]
    STG --> FCT[fct_occurrence<br/>incremental]
    DIM --> FCT
    SEED[region_map<br/>seed] --> FCT
    SNAP --> HIST[occurrence_history<br/>view]
```

- **Зависимости:** `source('ods','occurrence')` и `ref(...)` между моделями, seed и snapshot.
- **Материализации осмысленные:**
  - `view` для staging — данные не копируются;
  - `table` для маленького справочника;
  - `incremental` (delete+insert по `occurrence_id`) для факта — обрабатываются только строки, изменённые в последнем пакете;
  - `snapshot` для истории.
- **Тесты:** в [`schema.yml`](dbt/models/schema.yml) и [`tests/`](dbt/tests).
- **Запуск из DAG:** 4 задачи `BashOperator` — `dbt seed` → `dbt snapshot` → `dbt run` → `dbt test`. Падение любого теста делает задачу `failed`.

---

## 9. SCD2

| | |
|---|---|
| Сущность | наблюдение GBIF |
| Бизнес-ключ | `occurrence_id` |
| Реализация | dbt snapshot [`occurrence_scd2`](dbt/snapshots/occurrence_scd2.sql), `strategy='timestamp'`, `updated_at='changed_at'` |
| Атрибуты истории | вид, научное название, категория МСОП, `is_domestic`, тип записи, дата, регион, координаты, `is_deleted` |
| Интервалы | `dbt_valid_from` / `dbt_valid_to`; в `dds.occurrence_history`: `valid_from`, `valid_to` (`9999-12-31` для актуальной), **`is_current`** |
| Время границ | **время среза источника** (`batch_ts` пакета, в котором замечено изменение), а не время запуска dbt. Так история воспроизводима при повторном прогоне |
| Удаления | запись мягко удаляется в ODS, поэтому в истории появляется **новая версия с `is_deleted = true`**, прежняя закрывается. Если запись вернулась, создаётся ещё одна версия |
| Повтор | повтор пакета не меняет `changed_at`, поэтому новых версий нет |
| Контроль | dbt-тесты [`scd2_single_current_version`](dbt/tests/scd2_single_current_version.sql) (не больше одной актуальной версии) и [`scd2_intervals_contiguous`](dbt/tests/scd2_intervals_contiguous.sql) (интервалы не пересекаются и идут встык) |

Реальный вывод после всех запусков ([`evidence/report_after_api.txt`](evidence/report_after_api.txt), раздел 6):

```
 occurrence_id |     species      | state_province | is_deleted | valid_from |  valid_to
---------------+------------------+----------------+------------+------------+------------
    5938164064 | Felis silvestris | Tver'          | f          | 2026-12-01 | 2026-12-08   <- переопределён вид
    5938164064 | Felis catus      | Tver'          | f          | 2026-12-08 | актуальная
    6129846714 | Felis catus      | ∅              | f          | 2026-12-01 | 2026-12-08   <- уточнён регион
    6129846714 | Felis catus      | Kursk          | f          | 2026-12-08 | актуальная
    6129888135 | Felis catus      | Tula           | f          | 2026-12-01 | 2026-12-08
    6129888135 | Felis catus      | Tula           | t          | 2026-12-08 | 2026-12-10   <- удалён в источнике
    6129888135 | Felis catus      | Tula           | f          | 2026-12-10 | актуальная   <- снова появился (живой GBIF)
```

Из чего складываются версии:
- после пакета 2: **307 версий = 285 начальных + 4 изменения + 3 удаления + 15 новых**;
- после повтора пакета 2: по-прежнему **307**, новых версий нет;
- после реального среза: 5 229 = 307 + 4 919 новых + 3 восстановления.

У каждого наблюдения ровно одна актуальная версия: тест `scd2_single_current_version` проходит. Интервалы идут встык без пересечений: тест `scd2_intervals_contiguous` проходит.

---

## 10. Как запустить

Нужны: Docker Desktop (выделите ему не меньше 4 ГБ памяти), git.

```bash
# 1. Клонировать и подготовить окружение
git clone https://github.com/LeonidVM/hw-2.git
cd hw-2
cp .env.example .env
mkdir -p data/landing

# 2. Собрать образ и поднять стек (первый раз 3–5 минут)
docker compose up -d --build
docker compose ps        # airflow-webserver и airflow-scheduler: (healthy)
# UI: http://localhost:8080 (логин/пароль — AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD из .env)

# 3. Демонстрация инкремента на зафиксированных пакетах (по порядку, по одной команде!)
bash scripts/run_batch.sh file sample_data/demo-2026-12-01.jsonl.gz          # пакет 1
bash scripts/run_batch.sh file sample_data/demo-2026-12-08.jsonl.gz          # пакет 2
bash scripts/run_batch.sh file sample_data/demo-2026-12-08.jsonl.gz          # повтор пакета 2
bash scripts/run_batch.sh file sample_data/demo-2026-12-15-broken.jsonl.gz   # ожидаемо failed

# 4. Отчёт по всем слоям
bash scripts/report.sh

# 5. (Опционально) реальный срез GBIF поверх демо: ~5 200 записей, 2–20 минут
bash scripts/run_batch.sh api
```

Запуск через UI: **DAGs → gbif_felidae_incremental → ▶ Trigger DAG w/ config**, затем `{"source": "file", "batch_file": "sample_data/demo-2026-12-01.jsonl.gz"}`.

Начать демонстрацию заново: `bash scripts/reset_dwh.sh` (очищает схемы хранилища). Остановить всё: `docker compose down`, вместе с данными: `docker compose down -v`.

### Чтение каждого слоя

```bash
bash scripts/psql.sh -c "SELECT * FROM meta.batch_log ORDER BY batch_ts"                       # прогресс
bash scripts/psql.sh -c "SELECT * FROM meta.batch_runs ORDER BY logged_at"                     # каждый запуск
bash scripts/psql.sh -c "SELECT batch_id, count(*) FROM raw.gbif_occurrence GROUP BY 1"        # raw
bash scripts/psql.sh -c "SELECT count(*), count(*) FILTER (WHERE is_deleted) FROM ods.occurrence"  # ods
bash scripts/psql.sh -c "SELECT batch_id, reason, count(*) FROM ods.occurrence_quarantine GROUP BY 1, 2"  # карантин
bash scripts/psql.sh -c "SELECT * FROM dds.dim_taxon"                                          # dds
bash scripts/psql.sh -c "SELECT count(*) FROM dds.fct_occurrence"
bash scripts/psql.sh -c "SELECT * FROM dds.occurrence_history WHERE occurrence_id IN (SELECT occurrence_id FROM dds.occurrence_scd2 GROUP BY 1 HAVING count(*) > 1) ORDER BY 2, valid_from"  # SCD2
bash scripts/psql.sh -c "SELECT batch_id, check_name, severity, violations, passed FROM meta.dq_results ORDER BY id"  # проверки
```

Или с компьютера любым клиентом: `localhost:5433`, БД `dwh`, логин/пароль `DWH_USER` / `DWH_PASSWORD` из `.env`.

### Секреты

Логины и пароли хранятся только в `.env` (он в `.gitignore`), в репозитории лежит безопасный шаблон [`.env.example`](.env.example). Подключение Airflow к хранилищу — **Airflow Connection** `dwh_postgres`, задаётся переменной окружения `AIRFLOW_CONN_DWH_POSTGRES` в `docker-compose.yml`. dbt читает те же переменные.

---

## 11. Структура репозитория

```
hw-2/
├── README.md
├── .env.example                 # шаблон настроек (без реальных секретов)
├── .gitignore
├── docker-compose.yml           # Airflow (webserver, scheduler, init) + Postgres метаданных + DWH
├── Dockerfile                   # apache/airflow:2.10.5 + dbt в отдельном venv
├── requirements.txt             # зависимости dbt
├── dags/
│   └── gbif_felidae_dag.py      # DAG
├── src/gbif_etl/                # логика задач: extract, landing, raw, ods, dq, batches, demo
├── sql/
│   ├── ddl.sql                  # схемы и таблицы слоёв
│   ├── ods_merge.sql            # инкремент raw -> ods
│   └── report.sql               # отчёт по слоям
├── dbt/                         # модели, snapshot (SCD2), seed, тесты
├── sample_data/                 # 3 демо-пакета + manifest + генератор
├── scripts/                     # run_batch.sh, report.sh, psql.sh, reset_dwh.sh
└── evidence/                    # логи, отчёты и скриншоты запусков
```

---

## 12. Подтверждения (evidence)

| Сценарий | Файл |
|---|---|
| Graph DAG успешного запуска (пакет 1, все 11 задач success) | [`evidence/01_dag_graph_success.png`](evidence/01_dag_graph_success.png) |
| Лог `merge_ods` пакета 2: вставлено 15, изменено 4, удалено 3 | [`evidence/02_log_merge_ods_demo_08.png`](evidence/02_log_merge_ods_demo_08.png) |
| Лог `merge_ods` повтора: 0 / 0 / 0 | [`evidence/03_log_merge_ods_repeat.png`](evidence/03_log_merge_ods_repeat.png) |
| Graph DAG «битого» пакета: `dq_batch` failed | [`evidence/04_dag_graph_dq_failed.png`](evidence/04_dag_graph_dq_failed.png) |
| Лог `dq_batch` с нарушением | [`evidence/05_log_dq_batch_failed.png`](evidence/05_log_dq_batch_failed.png) |
| Grid: все 5 запусков рядом | [`evidence/06_dag_grid_all_runs.png`](evidence/06_dag_grid_all_runs.png) |
| Вывод `run_batch.sh` всех 5 запусков (статусы задач) | [`evidence/run_batch_log.txt`](evidence/run_batch_log.txt) |
| Отчёт по слоям после пакета 1 | [`evidence/report_after_demo_01.txt`](evidence/report_after_demo_01.txt) |
| Отчёт после пакета 2, повтора и «битого» пакета | [`evidence/report_final.txt`](evidence/report_final.txt) |
| Отчёт после реального среза GBIF | [`evidence/report_after_api.txt`](evidence/report_after_api.txt) |

---

## 13. Что можно улучшить

- **Не тянуть полный срез каждый раз.** Для больших срезов нужен асинхронный [GBIF Download API](https://techdocs.gbif.org/en/data-use/api-downloads) (с регистрацией) с выгрузкой в объектное хранилище (MinIO), а raw стоит хранить в Parquet.
- **Расписание.** Сейчас запуски ручные, по одному пакету. В проде — `schedule="@daily"` с обычной логической датой.
- **Срок хранения raw.** Пакеты копятся бесконечно; нужна политика хранения (например, последние N срезов) или партиционирование по `batch_id`.
- **Справочник видов.** Синонимы (`Felis manul` / `Otocolobus manul`) и единая категория МСОП по данным `/v1/species/{key}`.
- **Перепроверка карантина.** Если запись вернулась исправленной, отмечать, что карантин снят.
- **Алерты.** Отправка уведомления (Telegram/почта) из `on_failure_callback`.
- **Airflow 3.x.** Перейти, когда для учебного стенда устоится официальный compose.
