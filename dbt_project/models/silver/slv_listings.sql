{#-
    SILVER: one row per listing (source_name + listing_id) = its latest version,
    cleaned, typed and conformed. Structured values from the listing's detail page
    (slv_listing_details) win over values parsed from the search-result card text.
    Incremental: only listings whose card OR detail page changed are re-processed.
-#}
{{
    config(
        materialized='incremental',
        unique_key='listing_sk',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[
            {'columns': ['listing_sk'], 'unique': True},
            {'columns': ['source_name', 'listing_id']},
            {'columns': ['city']},
        ]
    )
}}

with changed as (

    select distinct source_name, listing_id
    from {{ ref('stg_raw_listings') }}
    {#- `dbt build --vars '{reprocess_all: true}'` re-parses every listing (e.g. after
        adding a column) while keeping inserted_at, unlike --full-refresh. -#}
    {% if is_incremental() and not var('reprocess_all', false) %}
    where bronze_updated_at > (
        select coalesce(max(bronze_updated_at), '1900-01-01'::timestamptz) from {{ this }}
    )
    {%- set existing = adapter.get_columns_in_relation(this) | map(attribute='name') | list %}
    {%- if 'detail_updated_at' in existing %}
    union
    -- detail page (re)loaded since the last run
    select source_name, listing_id
    from {{ ref('slv_listing_details') }}
    where updated_at > (
        select coalesce(max(detail_updated_at), '1900-01-01'::timestamptz) from {{ this }}
    )
    {%- endif %}
    {% endif %}

),

versions as (

    select
        s.*,
        row_number() over w_desc                                  as version_rank,
        count(*) over w_all                                       as version_count,
        min(s.first_seen_at) over w_all                           as listing_first_seen_at,
        max(s.last_seen_at) over w_all                            as listing_last_seen_at,
        max(s.bronze_updated_at) over w_all                       as max_bronze_updated_at
    from {{ ref('stg_raw_listings') }} s
    inner join changed c using (source_name, listing_id)
    window
        w_all  as (partition by s.source_name, s.listing_id),
        w_desc as (partition by s.source_name, s.listing_id
                   order by s.last_seen_at desc, s.first_seen_at desc, s.raw_id desc)

),

nearby as (

    select
        source_name, listing_id,
        min(distance_km) filter (where poi_group = 'education')  as nearest_school_km,
        min(distance_km) filter (where poi_group = 'healthcare') as nearest_hospital_km,
        min(distance_km) filter (where poi_group = 'shopping')   as nearest_shopping_km,
        min(distance_km) filter (where poi_group = 'transport')  as nearest_transport_km,
        min(distance_km) filter (where poi_group = 'toll')       as nearest_toll_km
    from {{ ref('slv_listing_poi') }}
    group by 1, 2

),

latest as (

    select
        v.*,
        -- detail page (NULL when not crawled yet)
        d.listing_sk is not null                                  as has_detail,
        d.description_full                                        as d_description,
        d.facilities_text                                         as d_facilities_text,
        d.certificate as d_certificate, d.electricity_va as d_electricity_va,
        d.floors as d_floors, d.unit_floor as d_unit_floor,
        d.carport_count as d_carport_count, d.garage_count as d_garage_count,
        d.maid_bedrooms as d_maid_bedrooms, d.maid_bathrooms as d_maid_bathrooms,
        d.road_width_cars as d_road_width_cars, d.road_width_m as d_road_width_m,
        d.facing as d_facing, d.furnishing as d_furnishing, d.water_source as d_water_source,
        d.market_type as d_market_type, d.building_condition as d_building_condition,
        d.building_year as d_building_year, d.renovation_year as d_renovation_year,
        d.view as d_view, d.is_hook as d_is_hook, d.payment_method as d_payment_method,
        d.kpr_available as d_kpr_available, d.is_negotiable as d_is_negotiable,
        d.is_auction as d_is_auction, d.has_pool as d_has_pool,
        d.is_gated_community as d_is_gated_community,
        d.latitude as d_latitude, d.longitude as d_longitude, d.full_address as d_full_address,
        d.date_posted as d_date_posted, d.date_modified as d_date_modified,
        d.detail_price_raw as d_price_raw, d.detail_price_idr as d_price_idr,
        d.old_price_idr as d_old_price_idr, d.cross_post_listing_id as d_cross_post_listing_id,
        d.poi_count as d_poi_count, d.is_removed as d_is_removed,
        d.detail_scraped_at as d_detail_scraped_at, d.updated_at as d_updated_at,
        n.nearest_school_km, n.nearest_hospital_km, n.nearest_shopping_km,
        n.nearest_transport_km, n.nearest_toll_km,
        -- text blob used as fallback when a dedicated selector failed
        concat_ws(' | ', v.specs_raw, v.title_raw, v.card_text)   as spec_text,
        -- everything the ad says (card + full detail description + facilities)
        lower(concat_ws(' | ', v.title_raw, d.description_full, v.description_raw,
                        v.specs_raw, v.card_text, d.facilities_text))
                                                                  as detail_text,
        -- location parts counted from the end: "..., District, City[, Province]"
        {{ nth_from_end('location_raw', 1) }}                      as loc_p1,
        {{ nth_from_end('location_raw', 2) }}                      as loc_p2,
        {{ nth_from_end('location_raw', 3) }}                      as loc_p3,
        coalesce(lower({{ nth_from_end('location_raw', 1) }}) ~ {{ province_regex() }}, false)
                                                                  as loc_has_province
    from versions v
    left join {{ ref('slv_listing_details') }} d
        on d.source_name = v.source_name and d.listing_id = v.listing_id
    left join nearby n
        on n.source_name = v.source_name and n.listing_id = v.listing_id
    where v.version_rank = 1

),

parsed as (

    select
        {{ surrogate_key(['source_name', 'listing_id']) }}       as listing_sk,
        source_name,
        listing_id,
        record_hash,

        -- descriptive
        left(title_raw, 500)                                      as title,
        lower(property_type)                                      as property_type,
        lower(listing_type)                                       as listing_type,
        listing_url,
        image_url,
        agent_name_raw                                            as agent_name,
        coalesce(d_description, description_raw)                 as description,

        -- price
        coalesce(d_price_raw, price_raw, {{ extract_price_text('card_text') }}) as price_text,
        coalesce(d_price_idr,
                 {{ parse_idr_price("coalesce(price_raw, " ~ extract_price_text('card_text') ~ ")") }})
                                                                  as price_idr,
        upper(currency)                                           as currency,
        case
            when lower(listing_type) <> 'rent' then null
            when lower(coalesce(price_raw, card_text)) ~ '(/|per)\s*(tahun|thn|th|year|yr)' then 'yearly'
            when lower(coalesce(price_raw, card_text)) ~ '(/|per)\s*(bulan|bln|month|mo)'   then 'monthly'
            when lower(coalesce(price_raw, card_text)) ~ '(/|per)\s*(minggu|week)'          then 'weekly'
            when lower(coalesce(price_raw, card_text)) ~ '(/|per)\s*(hari|day|malam|night)' then 'daily'
            else 'unknown'
        end                                                       as rent_period,

        -- specs
        coalesce(
            {{ parse_room_count('bedrooms_raw') }},
            {{ extract_count('spec_text', 'kt|kamar tidur|k\\.\\s*tidur|bedrooms?|bed') }}
        )                                                         as bedrooms,
        coalesce(
            {{ parse_room_count('bathrooms_raw') }},
            {{ extract_count('spec_text', 'km|kamar mandi|k\\.\\s*mandi|bathrooms?|bath') }}
        )                                                         as bathrooms,
        coalesce(
            {{ parse_number('land_area_raw') }},
            {{ extract_area('spec_text', 'lt|luas tanah|land') }}
        )                                                         as land_area_m2,
        coalesce(
            {{ parse_number('building_area_raw') }},
            {{ extract_area('spec_text', 'lb|luas bangunan|building') }}
        )                                                         as building_area_m2,

        -- location: "[..., ]District, City[, Province]" -> district / city / province
        location_raw,
        -- province named in the location text, else the province of the search page
        coalesce(case when loc_has_province then loc_p1 end, province_filter)
                                                                  as province_raw,
        province_filter,
        initcap(case when loc_has_province then loc_p3 else loc_p2 end) as district,
        initcap(trim(regexp_replace(
            lower(case when loc_has_province and loc_p2 is not null then loc_p2 else loc_p1 end),
            '^(kota|kab\.?|kabupaten)\s+', ''
        )))                                                       as city,
        upper(country)                                            as country,

        -- features: detail-page specification first, then the ad text (NULL = not mentioned)
        coalesce(d_electricity_va, {{ extract_electricity_va('detail_text') }}) as electricity_va,
        coalesce(d_certificate, {{ extract_certificate('detail_text') }})       as certificate,
        {{ extract_building_permit('detail_text') }}              as has_building_permit,
        case when lower(property_type) <> 'apartment'
             then coalesce(d_floors, {{ extract_floors('detail_text') }}) end         as floors,
        case when lower(property_type) = 'apartment'
             then coalesce(d_unit_floor, {{ extract_unit_floor('detail_text') }}) end as unit_floor,
        coalesce(d_carport_count, {{ extract_carport_count('carports_raw', 'detail_text') }}) as carport_count,
        d_garage_count                                            as garage_count,
        case when coalesce(d_carport_count, 0) + coalesce(d_garage_count, 0) > 0 then true
             else {{ extract_has_carport('carports_raw', 'detail_text') }} end  as has_carport,
        d_maid_bedrooms                                           as maid_bedrooms,
        d_maid_bathrooms                                          as maid_bathrooms,
        coalesce(d_furnishing, {{ extract_furnishing('detail_text') }})       as furnishing,
        coalesce(d_facing, {{ extract_facing('detail_text') }})               as facing,
        coalesce(d_water_source, {{ extract_water_source('detail_text') }})   as water_source,
        coalesce(d_market_type, {{ extract_condition('detail_text') }})       as property_condition,
        d_building_condition                                      as building_condition,
        d_building_year                                           as building_year,
        d_renovation_year                                         as renovation_year,
        d_view                                                    as view,
        d_is_hook                                                 as is_hook,
        d_payment_method                                          as payment_method,
        coalesce(d_is_auction, {{ extract_is_auction('detail_text', 'agent_name_raw') }}) as is_auction,
        coalesce(d_kpr_available, {{ extract_kpr_available('detail_text') }})  as kpr_available,
        coalesce(d_is_negotiable, {{ extract_is_negotiable('detail_text') }})  as is_negotiable,
        coalesce(d_has_pool, {{ extract_has_pool('detail_text') }})            as has_pool,
        coalesce(d_is_gated_community, {{ extract_is_gated('detail_text') }})  as is_gated_community,

        -- road in front of the property
        coalesce(d_road_width_cars, {{ extract_road_width_cars('detail_text') }}) as road_width_cars,
        coalesce(d_road_width_m, {{ extract_road_width_m('detail_text') }})       as road_width_m,

        -- nearby places: mentioned in the ad, or a place of that kind within 2 km (detail page)
        coalesce({{ near_flag('detail_text', '(\mtol\M|\mtoll\M)') }},
                 case when nearest_toll_km <= 2 then true end)      as near_toll,
        coalesce({{ near_flag('detail_text', '(sekolah|school|\msdn?\M|\msmp\M|\msma\M)') }},
                 case when nearest_school_km <= 2 then true end)    as near_school,
        {{ near_flag('detail_text', '(kampus|universitas|\muniv\M|politeknik|institut)') }}
                                                                  as near_campus,
        coalesce({{ near_flag('detail_text', '(rumah\s*sakit|\mrsu?d?\s|hospital|klinik|puskesmas|fasilitas\s*kesehatan)') }},
                 case when nearest_hospital_km <= 2 then true end)  as near_hospital,
        coalesce({{ near_flag('detail_text', '(\mmall\M|plaza|perbelanjaan|supermarket|\mpasar\M|minimarket|indomaret|alfamart)') }},
                 case when nearest_shopping_km <= 2 then true end)  as near_shopping,
        coalesce({{ near_flag('detail_text', '(stasiun|\mkrl\M|\mmrt\M|\mlrt\M|busway|transjakarta|\mhalte\M|terminal|transportasi\s*umum|commuter)') }},
                 case when nearest_transport_km <= 2 then true end) as near_public_transport,
        {{ near_flag('detail_text', '(bandara|airport)') }}       as near_airport,
        nearest_school_km,
        nearest_hospital_km,
        nearest_shopping_km,
        nearest_transport_km,
        d_poi_count                                               as nearby_places_count,

        -- position & dates
        d_latitude                                                as latitude,
        d_longitude                                               as longitude,
        d_full_address                                            as full_address,
        d_date_posted                                             as date_posted,
        posted_at_raw                                             as listing_updated_text,
        coalesce(d_date_modified, {{ parse_listing_updated_date('posted_at_raw', 'scraped_at') }})
                                                                  as listing_updated_at,
        d_old_price_idr                                           as old_price_idr,
        d_cross_post_listing_id                                   as cross_post_listing_id,

        -- detail page status
        has_detail,
        coalesce(d_is_removed, false)                             as is_removed,
        d_detail_scraped_at                                       as detail_scraped_at,
        d_updated_at                                              as detail_updated_at,

        -- crawl / lineage
        parser,
        fetcher,
        version_count,
        listing_first_seen_at                                     as first_seen_at,
        listing_last_seen_at                                      as last_seen_at,
        scraped_at                                                as latest_version_scraped_at,
        batch_id                                                  as latest_version_batch_id,
        last_batch_id,
        object_key,
        max_bronze_updated_at                                     as bronze_updated_at

    from latest

),

final as (

    select
        p.*,
        case
            when p.price_idr is null then null
            when coalesce(p.building_area_m2, p.land_area_m2) >= {{ var('min_valid_area_m2') }}
                 and p.listing_type = 'sale'
                then round(p.price_idr / coalesce(p.building_area_m2, p.land_area_m2), 2)
        end                                                       as price_per_m2,
        (
            p.price_idr between {{ var('min_valid_price_idr') }} and {{ var('max_valid_price_idr') }}
        )                                                         as is_price_valid,
        (p.title is not null and p.listing_url is not null)       as is_complete
    from parsed p

),

flagged as (

    select
        f.*,
        -- row-level data-quality checks (gold adds market outliers / cross-site duplicates)
        nullif(array_to_string(array_remove(array[
            case when lower(concat_ws(' ', f.title, left(f.description, 300)))
                      ~ '\m(test|testing|dummy|percobaan|jangan\s*dibeli)\M'    then 'test_listing' end,
            case when f.price_idr is null                                   then 'missing_price' end,
            case when f.price_idr is not null and not f.is_price_valid      then 'price_out_of_range' end,
            case when f.listing_type = 'sale' and f.property_type = 'house'
                      and f.price_idr < 50000000
                      and f.is_auction is not true                          then 'sale_price_too_low' end,
            case when f.listing_type = 'rent' and f.rent_period = 'monthly'
                      and f.price_idr > 1000000000                          then 'rent_price_too_high' end,
            case when f.land_area_m2 > 1000000 or f.building_area_m2 > 100000 then 'implausible_area' end,
            case when f.property_type = 'house' and f.land_area_m2 >= 10
                      and f.building_area_m2 > 6 * f.land_area_m2           then 'building_much_larger_than_land' end,
            case when f.city is null                                        then 'missing_location' end,
            case when f.listing_id like 'h\_%'                              then 'no_listing_url' end,
            case when f.is_removed                                          then 'removed_from_site' end
        ]::text[], null), ','), '')                          as quality_flags  -- comma separated
    from final f

)

select
    f.*,
    {% if is_incremental() %}
    coalesce(t.inserted_at, now())                                as inserted_at,
    {% else %}
    now()                                                         as inserted_at,
    {% endif %}
    now()                                                         as updated_at,
    {{ audit_columns() }}
from flagged f
{% if is_incremental() %}
left join {{ this }} t on t.listing_sk = f.listing_sk
{% endif %}
