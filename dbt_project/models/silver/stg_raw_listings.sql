{{ config(materialized='view') }}

with source as (

    select * from {{ source('bronze', 'raw_listings') }}

)

select
    -- keys
    raw_id,
    source_name,
    listing_id,
    record_hash,

    -- raw business fields (as crawled)
    nullif(trim(payload ->> 'title'), '')          as title_raw,
    nullif(trim(payload ->> 'price'), '')          as price_raw,
    nullif(trim(payload ->> 'location'), '')       as location_raw,
    nullif(trim(payload ->> 'specs'), '')          as specs_raw,
    nullif(trim(payload ->> 'bedrooms'), '')       as bedrooms_raw,
    nullif(trim(payload ->> 'bathrooms'), '')      as bathrooms_raw,
    nullif(trim(payload ->> 'land_area'), '')      as land_area_raw,
    nullif(trim(payload ->> 'building_area'), '')  as building_area_raw,
    nullif(trim(payload ->> 'carports'), '')       as carports_raw,
    nullif(trim(payload ->> 'agent_name'), '')     as agent_name_raw,
    nullif(trim(payload ->> 'posted_at'), '')      as posted_at_raw,
    nullif(trim(payload ->> 'description'), '')    as description_raw,
    nullif(trim(payload ->> 'project_name'), '')   as project_name_raw,
    nullif(trim(payload ->> 'facilities'), '')     as facilities_raw,
    nullif(trim(payload ->> 'image_url'), '')      as image_url,
    coalesce(listing_url, payload ->> 'url')       as listing_url,
    payload ->> '_card_text'                       as card_text,
    payload ->> '_parser'                          as parser,

    -- crawl context
    payload ->> 'property_type'                    as property_type,
    payload ->> 'listing_type'                     as listing_type,
    coalesce(payload ->> 'price_currency', payload ->> 'currency', 'IDR') as currency,
    payload ->> 'country'                          as country,
    nullif(payload ->> 'province_filter', '')      as province_filter,  -- province of the search page
    payload ->> 'page_url'                         as page_url,
    (payload ->> 'page_number')::int               as page_number,
    (payload ->> 'position')::int                  as page_position,
    payload ->> 'fetcher'                          as fetcher,

    -- lineage & audit
    batch_id,
    last_batch_id,
    object_key,
    scraped_at,
    first_seen_at,
    last_seen_at,
    ingestion_date,
    inserted_at                                    as bronze_inserted_at,
    updated_at                                     as bronze_updated_at

from source
