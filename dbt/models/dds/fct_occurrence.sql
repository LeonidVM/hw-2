-- Наблюдения детального слоя: 1 строка = 1 occurrence_id (текущее состояние).
-- incremental: на каждом запуске обрабатываются только строки ODS, изменённые
-- в последнем пакете (changed_at >= максимум уже загруженного), по ключу delete+insert.
{{
    config(
        materialized='incremental',
        unique_key='occurrence_id',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns'
    )
}}

select
    o.occurrence_id,
    t.taxon_id,
    o.basis_of_record,
    o.event_date,
    o.event_datetime_local,
    o.latitude,
    o.longitude,
    o.coordinate_uncertainty_m,
    o.state_province,
    r.region_ru,
    r.is_russia                       as region_is_russia,
    o.dataset_key,
    o.license,
    o.is_domestic,
    o.is_deleted,
    o.changed_at
from {{ ref('stg_ods__occurrence') }} o
join {{ ref('dim_taxon') }} t
    on t.taxon_name = o.taxon_name
left join {{ ref('region_map') }} r
    on r.state_province = o.state_province

{% if is_incremental() %}
where o.changed_at >= (select coalesce(max(changed_at), '1900-01-01'::timestamptz) from {{ this }})
{% endif %}
