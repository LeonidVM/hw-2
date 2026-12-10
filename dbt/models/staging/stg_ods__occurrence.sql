-- Staging: выбор и переименование полей источника, без бизнес-логики.
-- Удалённые записи НЕ отфильтрованы: признак is_deleted нужен инкрементальной модели.
select
    occurrence_id,
    coalesce(species, scientific_name) as taxon_name,
    species,
    scientific_name,
    genus,
    taxon_rank,
    iucn_category,
    is_domestic,
    basis_of_record,
    event_date,
    event_datetime_local,
    latitude,
    longitude,
    coordinate_uncertainty_m,
    state_province,
    dataset_key,
    license,
    is_deleted,
    changed_at
from {{ source('ods', 'occurrence') }}
