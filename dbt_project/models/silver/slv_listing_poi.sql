{#-
    SILVER: nearby places of each listing (from its latest detail page), one row per
    (listing, place). Distances come from the site (99.co) or are computed from the
    coordinates on the page (Lamudi). Rebuilt fully on every run (small table).
-#}
{{ config(materialized='table', indexes=[{'columns': ['listing_sk']}, {'columns': ['poi_group']}]) }}

with latest as (

    select distinct on (source_name, listing_id)
        source_name, listing_id, poi, scraped_at, batch_id
    from {{ ref('stg_raw_listing_details') }}
    where http_status = 200
    order by source_name, listing_id, last_seen_at desc, raw_detail_id desc

)

select
    {{ surrogate_key(['l.source_name', 'l.listing_id']) }}                       as listing_sk,
    l.source_name,
    l.listing_id,
    p.ordinality::int                                                            as poi_position,
    nullif(trim(p.value ->> 'name'), '')                                         as poi_name,
    nullif(trim(p.value ->> 'category'), '')                                     as poi_category,
    {{ poi_group("p.value ->> 'category'") }}                                    as poi_group,
    nullif(p.value ->> 'distance_km', '')::numeric(10, 3)                        as distance_km,
    l.scraped_at                                                                 as detail_scraped_at,
    l.batch_id                                                                   as detail_batch_id,
    now()                                                                        as inserted_at,
    now()                                                                        as updated_at,
    {{ audit_columns() }}
from latest l
cross join lateral jsonb_array_elements(l.poi) with ordinality as p(value, ordinality)
where nullif(trim(p.value ->> 'name'), '') is not null
