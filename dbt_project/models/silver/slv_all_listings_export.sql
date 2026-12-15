{#-
    SILVER: analysis-ready, all-source export in a stable field layout.
    Unlike slv_listings_analytics, this keeps rentals, lower-confidence rows,
    and cross-site duplicates so one source's records are never hidden by QA.
-#}
{{ config(materialized='view') }}

with latest_raw as (

    select distinct on (source_name, listing_id)
        source_name,
        listing_id,
        specs_raw,
        project_name_raw,
        facilities_raw,
        page_url,
        page_number,
        ingestion_date
    from {{ ref('stg_raw_listings') }}
    order by source_name, listing_id, last_seen_at desc, raw_id desc

),

latest_detail as (

    select distinct on (source_name, listing_id)
        source_name,
        listing_id,
        detail_price_raw,
        attributes
    from {{ ref('stg_raw_listing_details') }}
    where http_status = 200
    order by source_name, listing_id, last_seen_at desc, raw_detail_id desc

)

select
    l.source_name,
    l.listing_id,
    l.record_hash,
    l.listing_type,
    l.property_type,
    l.title,
    l.price_text                                             as price,
    coalesce(d.full_address, l.location_raw)                 as location,
    coalesce(l.bedrooms, nullif(substring(coalesce(attrs.attributes ->> 'kamar_tidur',
                                                   attrs.attributes ->> 'bedroom',
                                                   attrs.attributes ->> 'bedrooms')
                                          from '([0-9]+)'), '')::int)
                                                              as bedrooms,
    coalesce(l.bathrooms, nullif(substring(coalesce(attrs.attributes ->> 'kamar_mandi',
                                                    attrs.attributes ->> 'bathroom',
                                                    attrs.attributes ->> 'bathrooms')
                                           from '([0-9]+)'), '')::int)
                                                              as bathrooms,
    coalesce(l.land_area_m2,
             {{ parse_number("coalesce(attrs.attributes ->> 'luas_tanah', attrs.attributes ->> 'land_size', attrs.attributes ->> 'land_area')") }})
                                                              as land_area,
    coalesce(l.building_area_m2,
             {{ parse_number("coalesce(attrs.attributes ->> 'luas_bangunan', attrs.attributes ->> 'building_size', attrs.attributes ->> 'building_area')") }})
                                                              as building_area,
    coalesce(l.carport_count, nullif(substring(coalesce(attrs.attributes ->> 'garasi',
                                                        attrs.attributes ->> 'garage',
                                                        attrs.attributes ->> 'carport')
                                               from '([0-9]+)'), '')::int)
                                                              as carports,
    concat_ws(' | ', nullif(r.specs_raw, ''),
              nullif(attrs.attributes::text, '{}'))           as specs,
    coalesce(d.facilities_text, r.facilities_raw)             as facilities,
    r.project_name_raw                                        as project_name,
    l.listing_url                                             as url,
    l.image_url,
    l.currency,
    l.country,
    r.page_url,
    r.page_number,
    l.latest_version_scraped_at                               as scraped_at,
    l.first_seen_at,
    l.last_seen_at,
    r.ingestion_date,

    -- Detail-page enrichment. These columns are source-agnostic, so every
    -- marketplace export has the same raw + typed contract.
    l.price_text                                             as price_raw,
    l.price_idr                                              as price_numeric,
    attrs.detail_price_raw,
    l.description,
    d.detail_title,
    d.description_full                                      as detail_description,
    attrs.attributes                                        as detail_attributes,
    d.certificate,
    d.full_address,
    l.has_detail,
    d.latest_http_status                                    as detail_http_status,
    d.detail_scraped_at
from {{ ref('slv_listings') }} l
left join latest_raw r using (source_name, listing_id)
left join {{ ref('slv_listing_details') }} d using (source_name, listing_id)
left join latest_detail attrs using (source_name, listing_id)
