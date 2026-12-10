{#
  SCD2: история изменений наблюдения (бизнес-ключ occurrence_id).

  strategy='timestamp', updated_at='changed_at':
    changed_at в ODS = время среза (batch_ts) пакета, в котором запись появилась,
    изменилась или исчезла. Поэтому границы версий — это время срезов источника,
    а не время запуска dbt, и повтор пакета не создаёт новых версий
    (changed_at не меняется, если бизнес-поля не поменялись).

  Удаление: в ODS запись мягко удаляется (is_deleted = true, changed_at = batch_ts),
  поэтому в истории появляется новая версия с is_deleted = true, а прежняя закрывается.
#}
{% snapshot occurrence_scd2 %}

{{
    config(
        target_schema='dds',
        unique_key='occurrence_id',
        strategy='timestamp',
        updated_at='changed_at'
    )
}}

select
    occurrence_id,
    species,
    scientific_name,
    iucn_category,
    is_domestic,
    basis_of_record,
    event_date,
    state_province,
    latitude,
    longitude,
    is_deleted,
    changed_at
from {{ source('ods', 'occurrence') }}

{% endsnapshot %}
