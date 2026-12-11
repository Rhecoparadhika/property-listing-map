{#-
    GOLD: listings that need a human look before they are trusted in analysis
    (test ads, impossible prices/areas, price per m2 far from the city median).
    They are excluded from agg_price_by_location.
-#}
select
    listing_sk,
    source_name,
    listing_id,
    title,
    province,
    city,
    property_type,
    listing_type,
    rent_period,
    price_idr,
    price_per_m2,
    city_median_price_per_m2,
    price_per_m2_vs_city,
    land_area_m2,
    building_area_m2,
    is_auction,
    quality_flags,
    listing_url,
    first_seen_at,
    last_seen_at,
    is_active,
    {{ audit_columns() }}
from {{ ref('fct_listings') }}
where needs_review
