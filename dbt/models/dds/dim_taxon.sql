-- Справочник таксонов: 1 строка = 1 таксон (вид или, если вид не определён, научное название).
-- Пересобирается целиком (table): таксонов десятки, это дешевле и проще инкремента.
select
    md5(taxon_name)                                     as taxon_id,
    taxon_name,
    min(genus)                                          as genus,
    min(taxon_rank)                                     as taxon_rank,
    bool_or(is_domestic)                                as is_domestic,
    -- самая частая оценённая категория МСОП (в GBIF она у одного вида бывает разной)
    coalesce(
        mode() within group (order by iucn_category)
            filter (where iucn_category is not null and iucn_category <> 'NE'),
        'NE'
    )                                                   as iucn_category,
    min(changed_at)                                     as first_seen_at
from {{ ref('stg_ods__occurrence') }}
group by taxon_name
