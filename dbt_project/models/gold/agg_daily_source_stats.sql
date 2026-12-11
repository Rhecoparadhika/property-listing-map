{#- Daily crawl KPIs per website (from bronze versions + crawl audit). -#}
with versions as (

    select
        ingestion_date,
        source_name,
        count(*)                                    as new_versions,
        count(distinct listing_id)                  as listings_with_new_version
    from {{ ref('stg_raw_listings') }}
    group by 1, 2

),

new_listings as (

    select
        (first_seen_at at time zone '{{ var("timezone") }}')::date as ingestion_date,
        source_name,
        count(*)                                    as new_listings
    from {{ ref('slv_listings') }}
    group by 1, 2

),

batches as (

    select
        (started_at at time zone '{{ var("timezone") }}')::date as ingestion_date,
        source_name,
        count(*) filter (where batch_type = 'listing')                    as batches,
        coalesce(sum(records) filter (where batch_type = 'listing'), 0)   as records_crawled,
        coalesce(sum(pages_ok) filter (where batch_type = 'listing'), 0)  as pages_ok,
        coalesce(sum(pages_failed), 0)                                    as pages_failed,
        coalesce(sum(records) filter (where batch_type = 'detail'), 0)    as detail_pages_crawled,
        avg(extract(epoch from finished_at - started_at))
            filter (where batch_type = 'listing')::int                    as avg_batch_seconds
    from {{ source('bronze', 'crawl_batches') }}
    group by 1, 2

)

select
    {{ surrogate_key(['b.ingestion_date', 'b.source_name']) }} as daily_stats_sk,
    b.ingestion_date,
    b.source_name,
    b.batches,
    b.records_crawled,
    b.pages_ok,
    b.pages_failed,
    b.detail_pages_crawled,
    b.avg_batch_seconds,
    coalesce(v.new_versions, 0)                 as new_versions,
    coalesce(v.listings_with_new_version, 0)    as listings_with_new_version,
    coalesce(n.new_listings, 0)                 as new_listings,
    {{ audit_columns() }}
from batches b
left join versions v using (ingestion_date, source_name)
left join new_listings n using (ingestion_date, source_name)
