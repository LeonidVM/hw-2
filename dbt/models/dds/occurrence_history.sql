-- Удобное представление SCD2-истории: интервал действия версии и признак актуальности.
{{ config(materialized='view') }}

select
    dbt_scd_id                                              as version_id,
    occurrence_id,
    species,
    scientific_name,
    iucn_category,
    is_domestic,
    state_province,
    latitude,
    longitude,
    is_deleted,
    dbt_valid_from                                          as valid_from,
    coalesce(dbt_valid_to, '9999-12-31'::timestamptz)       as valid_to,
    dbt_valid_to is null                                    as is_current
from {{ ref('occurrence_scd2') }}
