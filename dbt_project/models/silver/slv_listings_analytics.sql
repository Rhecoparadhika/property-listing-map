{#-
    SILVER (analytics export): CLEAN for-sale listings, one row per unique ad.
    Removed (they stay in slv_listings):
      1. rent listings
      2. rows with any quality flag (test ads, no price, impossible price/area,
         no location, no listing URL, taken down by the site)
      3. price per m2 < price_m2_outlier_low x or > price_m2_outlier_high x the median of
         the same city & property type (same rule as gold.fct_listings)
      4. duplicates: the same ad on several sites or re-posted on one site
         (same property type, city, price, land area, building area, bedrooms; or the
         Rumah123 id 99.co gives for cross-posts). Kept: has detail page > Rumah123 >
         99.co > Lamudi > most recently seen. `duplicate_ads` = ads merged into the row.
    Backed up weekly to exports/latest/silver/slv_listings_analytics.csv.
-#}
{{ config(materialized='view') }}

with sale as (

    select *
    from {{ ref('slv_listings') }}
    where listing_type = 'sale'          -- buy only
      and quality_flags is null          -- no data-quality problem

),

keyed as (

    select
        s.*,
        -- 99.co cross-post of a Rumah123 ad that is also in the data -> same group
        case when s.cross_post_listing_id is not null and exists (
                 select 1 from sale r
                 where r.source_name = 'rumah123' and r.listing_id = s.cross_post_listing_id)
             then 'rumah123|' || s.cross_post_listing_id
             else s.source_name || '|' || s.listing_id
        end                                                             as ad_key,
        -- identical offer (needs at least a price and a building or land area)
        case when s.price_idr is not null
                  and coalesce(s.building_area_m2, s.land_area_m2) is not null
             then concat_ws('|', s.property_type, lower(s.city), s.price_idr,
                            coalesce(s.land_area_m2::text, '-'), coalesce(s.building_area_m2::text, '-'),
                            coalesce(s.bedrooms::text, '-'))
        end                                                             as offer_key,
        case s.source_name when 'rumah123' then 1 when 'ninety_nine' then 2 else 3 end
                                                                        as source_priority
    from sale s

),

ranked as (

    select
        k.*,
        row_number() over (partition by coalesce(k.offer_key, k.ad_key)
                           order by k.has_detail desc, k.source_priority, k.last_seen_at desc,
                                    k.listing_sk)                       as dedup_rank,
        count(*) over (partition by coalesce(k.offer_key, k.ad_key)) - 1 as duplicate_ads
    from keyed k

),

unique_ads as (

    -- one row per identical offer; drop cross-posts whose Rumah123 original is in the data
    select r.*
    from ranked r
    where r.dedup_rank = 1
      and not (r.source_name <> 'rumah123' and r.ad_key like 'rumah123|%')

),

city_market as (

    -- median price per m2 of UNIQUE ads (duplicates would bias it)
    select city, property_type,
           percentile_cont(0.5) within group (order by price_per_m2) as median_price_per_m2
    from unique_ads
    where price_per_m2 is not null
    group by 1, 2
    having count(*) >= {{ var('price_m2_outlier_min_listings') }}

),

clean as (

    select u.*
    from unique_ads u
    left join city_market m on m.city = u.city and m.property_type = u.property_type
    where u.price_per_m2 is null
       or m.median_price_per_m2 is null
       or u.price_per_m2 / nullif(m.median_price_per_m2, 0)
          between {{ var('price_m2_outlier_low') }} and {{ var('price_m2_outlier_high') }}

)

select
    -- identity
    listing_sk,
    source_name,
    listing_id,
    title,
    property_type,
    listing_type,
    listing_url,
    image_url,
    agent_name,

    -- price
    price_text,
    price_idr,
    currency,
    price_per_m2,
    old_price_idr,
    is_price_valid,

    -- size & rooms
    bedrooms,
    bathrooms,
    maid_bedrooms,
    maid_bathrooms,
    land_area_m2,
    building_area_m2,
    floors,
    unit_floor,

    -- location
    coalesce(province_raw, province_filter)          as province,
    city,
    district,
    location_raw,
    full_address,
    latitude,
    longitude,
    country,

    -- specification
    certificate,
    has_building_permit,
    electricity_va,
    carport_count,
    garage_count,
    has_carport,
    furnishing,
    facing,
    water_source,
    property_condition,
    building_condition,
    building_year,
    renovation_year,
    view,
    is_hook,
    road_width_cars,
    road_width_m,
    has_pool,
    is_gated_community,

    -- deal terms
    is_auction,
    kpr_available,
    is_negotiable,
    payment_method,

    -- nearby
    near_toll,
    near_school,
    near_campus,
    near_hospital,
    near_shopping,
    near_public_transport,
    near_airport,
    nearest_school_km,
    nearest_hospital_km,
    nearest_shopping_km,
    nearest_transport_km,
    nearby_places_count,

    -- text
    description,

    -- quality / de-duplication
    is_complete,
    has_detail,
    cross_post_listing_id,
    duplicate_ads,

    -- dates & audit
    date_posted,
    listing_updated_at,
    first_seen_at,
    last_seen_at,
    latest_version_scraped_at                       as scraped_at,
    detail_scraped_at,
    version_count,
    latest_version_batch_id                         as batch_id,
    inserted_at,
    updated_at
from clean
