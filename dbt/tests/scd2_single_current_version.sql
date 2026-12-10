-- SCD2: у каждого наблюдения не больше ОДНОЙ актуальной версии.
-- Тест падает, если запрос вернул хотя бы одну строку.
select
    occurrence_id,
    count(*) as current_versions
from {{ ref('occurrence_scd2') }}
where dbt_valid_to is null
group by occurrence_id
having count(*) > 1
