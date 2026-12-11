{#- Market overview of ACTIVE listings with a valid price (no flagged rows, no cross-site duplicates). -#}
select
    {{ surrogate_key(['d.province', 'd.region', 'f.city', 'f.property_type', 'f.listing_type', 'f.rent_period']) }}
                                                                    as agg_sk,
    d.province,
    d.region,
    f.city,
    f.property_type,
    f.listing_type,
    f.rent_period,
    count(*)                                                        as active_listings,
    count(distinct f.source_name)                                   as sources,
    round(avg(f.price_idr), 0)                                      as avg_price_idr,
    percentile_cont(0.5) within group (order by f.price_idr)        as median_price_idr,
    min(f.price_idr)                                                as min_price_idr,
    max(f.price_idr)                                                as max_price_idr,
    percentile_cont(0.5) within group (order by f.price_per_m2)     as median_price_per_m2,
    round(avg(f.bedrooms), 1)                                       as avg_bedrooms,
    round(avg(f.building_area_m2), 1)                               as avg_building_area_m2,
    round(avg(f.land_area_m2), 1)                                   as avg_land_area_m2,
    {{ audit_columns() }}
from {{ ref('fct_listings') }} f
left join {{ ref('dim_location') }} d on d.location_sk = f.location_sk
where f.is_active and f.is_price_valid and not f.needs_review and not f.is_cross_site_duplicate
group by 2, 3, 4, 5, 6, 7
