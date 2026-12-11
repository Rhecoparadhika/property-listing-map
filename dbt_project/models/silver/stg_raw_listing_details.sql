{{ config(materialized='view') }}

{#- Bronze detail-page payload flattened. Still raw strings; one row per version. -#}
select
    raw_detail_id,
    source_name,
    listing_id,
    record_hash,
    listing_record_hash,
    http_status,
    detail_url,

    nullif(trim(payload ->> 'title'), '')          as detail_title,
    nullif(trim(payload ->> 'description'), '')    as description_full,
    nullif(trim(payload ->> 'address'), '')        as address_raw,
    nullif(trim(payload ->> 'province'), '')       as province_raw,
    nullif(trim(payload ->> 'city'), '')           as city_raw,
    nullif(trim(payload ->> 'district'), '')       as district_raw,
    nullif(payload ->> 'latitude', '')             as latitude_raw,
    nullif(payload ->> 'longitude', '')            as longitude_raw,
    nullif(payload ->> 'date_posted', '')          as date_posted_raw,
    nullif(payload ->> 'date_modified', '')        as date_modified_raw,
    nullif(payload ->> 'price_text', '')           as detail_price_raw,
    nullif(payload ->> 'old_price', '')            as old_price_raw,
    coalesce(payload -> 'attributes', '{}'::jsonb) as attributes,
    coalesce(payload -> 'facilities', '[]'::jsonb) as facilities,
    coalesce(payload -> 'poi', '[]'::jsonb)        as poi,
    coalesce(payload -> 'flags', '{}'::jsonb)      as flags,
    payload ->> 'parser'                           as parser,
    payload ->> 'crawl_reason'                     as crawl_reason,

    batch_id,
    last_batch_id,
    object_key,
    scraped_at,
    first_seen_at,
    last_seen_at,
    ingestion_date,
    inserted_at                                    as bronze_inserted_at,
    updated_at                                     as bronze_updated_at
from {{ source('bronze', 'raw_listing_details') }}
