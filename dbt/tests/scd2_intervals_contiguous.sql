-- SCD2: интервалы версий одного наблюдения не пересекаются и идут встык:
-- valid_to предыдущей версии = valid_from следующей, valid_from < valid_to.
with versions as (
    select
        occurrence_id,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (partition by occurrence_id order by dbt_valid_from) as next_valid_from
    from {{ ref('occurrence_scd2') }}
)
select *
from versions
where (dbt_valid_to is not null and dbt_valid_to <= dbt_valid_from)
   or (next_valid_from is not null and (dbt_valid_to is null or dbt_valid_to <> next_valid_from))
