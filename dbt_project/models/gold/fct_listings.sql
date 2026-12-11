{#-
    GOLD: listing fact table, one row per listing, with market context (price per m2
    vs. the city median), cross-site duplicate detection and data-quality flags.
-#}
{{
    config(
        indexes=[
            {'columns': ['listing_sk'], 'unique': True},
            {'columns': ['location_sk']},
            {'columns': ['source_sk']},
        ]
    )
}}

with listings as (

    select
        l.*,
        {{ surrogate_key(['l.source_name']) }}                                   as source_sk,
        {{ surrogate_key(['l.country', "coalesce(l.city, 'Unknown')", "coalesce(l.district, 'Unknown')"]) }}
                                                                                as location_sk
    from {{ ref('slv_listings') }} l

),

-- typical price per m2 per city & property type (sale, clean rows, >= 5 listings)
city_market as (

    select
        city,
        property_type,
        count(*)                                                                as market_listings,
        percentile_cont(0.5) within group (order by price_per_m2)               as median_price_per_m2
    from listings
    where listing_type = 'sale'
      and price_per_m2 is not null
      and is_price_valid
      and coalesce(quality_flags, '') !~ '(test_listing|implausible_area|building_much_larger_than_land)'
    group by 1, 2
    having count(*) >= {{ var('price_m2_outlier_min_listings') }}

),

-- 99.co marks listings cross-posted from Rumah123 with the Rumah123 id
cross_posts as (

    select listing_id, listing_sk
    from listings
    where source_name = 'rumah123'

),

enriched as (

    select
        l.*,
        m.median_price_per_m2                                                   as city_median_price_per_m2,
        round((l.price_per_m2 / nullif(m.median_price_per_m2, 0))::numeric, 2)  as price_per_m2_vs_city,
        x.listing_sk                                                            as duplicate_of_listing_sk
    from listings l
    left join city_market m
        on m.city = l.city and m.property_type = l.property_type and l.listing_type = 'sale'
    left join cross_posts x
        on l.source_name <> 'rumah123' and x.listing_id = l.cross_post_listing_id

),

flagged as (

    select
        e.*,
        nullif(concat_ws(',',
            e.quality_flags,
            case when e.price_per_m2_vs_city < {{ var('price_m2_outlier_low') }}
                   or e.price_per_m2_vs_city > {{ var('price_m2_outlier_high') }} then 'price_m2_outlier' end,
            case when e.duplicate_of_listing_sk is not null then 'cross_site_duplicate' end
        ), '')                                                                  as all_quality_flags
    from enriched e

)

select
    listing_sk,
    source_sk,
    location_sk,
    source_name,
    listing_id,
    title,
    property_type,
    listing_type,
    rent_period,

    -- price
    price_idr,
    price_per_m2,
    city_median_price_per_m2,
    price_per_m2_vs_city,
    old_price_idr,
    currency,

    -- size & rooms
    bedrooms,
    bathrooms,
    maid_bedrooms,
    maid_bathrooms,
    land_area_m2,
    building_area_m2,
    floors,
    unit_floor,

    -- specification
    electricity_va,
    certificate,
    has_building_permit,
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

    -- location
    province_raw                                                                as province,
    city,
    district,
    full_address,
    latitude,
    longitude,

    -- links & dates
    listing_url,
    image_url,
    date_posted,
    listing_updated_at,

    -- quality
    is_price_valid,
    is_complete,
    has_detail,
    is_removed,
    duplicate_of_listing_sk,
    (duplicate_of_listing_sk is not null)                                       as is_cross_site_duplicate,
    all_quality_flags                                                           as quality_flags,
    coalesce(all_quality_flags ~ '(test_listing|price_out_of_range|sale_price_too_low|rent_price_too_high|implausible_area|building_much_larger_than_land|price_m2_outlier)', false)
                                                                                as needs_review,

    -- lifecycle
    version_count,
    first_seen_at,
    last_seen_at,
    (last_seen_at >= now() - interval '{{ var("stale_after_days") }} days' and not is_removed)
                                                                                as is_active,
    coalesce(
        case when date_posted <= last_seen_at::date then last_seen_at::date - date_posted end,
        date_part('day', last_seen_at - first_seen_at)::int
    )                                                                           as days_on_market,
    inserted_at,
    updated_at,
    {{ audit_columns() }}
from flagged
