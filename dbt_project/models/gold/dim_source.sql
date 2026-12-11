with listings as (

    select
        source_name,
        count(*)            as total_listings,
        min(first_seen_at)  as first_listing_seen_at,
        max(last_seen_at)   as last_listing_seen_at
    from {{ ref('slv_listings') }}
    group by 1

),

batches as (

    select
        source_name,
        count(*) filter (where batch_type = 'listing')  as total_batches,
        count(*) filter (where batch_type = 'detail')   as detail_batches,
        bool_or(coalesce((stats ->> 'blocked')::boolean, false))
            filter (where started_at > now() - interval '7 days') as blocked_last_7_days,
        count(*) filter (where status = 'success')      as successful_batches,
        count(*) filter (where status = 'failed')       as failed_batches,
        max(finished_at) filter (where status <> 'failed') as last_successful_crawl_at
    from {{ source('bronze', 'crawl_batches') }}
    group by 1

)

select
    {{ surrogate_key(['coalesce(l.source_name, b.source_name)']) }} as source_sk,
    coalesce(l.source_name, b.source_name)  as source_name,
    coalesce(l.total_listings, 0)           as total_listings,
    l.first_listing_seen_at,
    l.last_listing_seen_at,
    coalesce(b.total_batches, 0)            as total_batches,
    coalesce(b.detail_batches, 0)           as detail_batches,
    coalesce(b.blocked_last_7_days, false)  as blocked_last_7_days,
    coalesce(b.successful_batches, 0)       as successful_batches,
    coalesce(b.failed_batches, 0)           as failed_batches,
    b.last_successful_crawl_at,
    {{ audit_columns() }}
from listings l
full outer join batches b using (source_name)
