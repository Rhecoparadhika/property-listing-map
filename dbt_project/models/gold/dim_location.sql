with locations as (

    select
        coalesce(city, 'Unknown')     as city,
        coalesce(district, 'Unknown') as district,
        country,
        max(province_raw)             as province_from_listing
    from {{ ref('slv_listings') }}
    group by 1, 2, 3

)

select
    {{ surrogate_key(['l.country', 'l.city', 'l.district']) }} as location_sk,
    l.country,
    coalesce(m.province, l.province_from_listing, 'Unknown') as province,
    coalesce(m.region, 'Unknown')   as region,
    l.city,
    l.district,
    {{ audit_columns() }}
from locations l
left join {{ ref('city_province_mapping') }} m
    on lower(m.city) = lower(l.city)
