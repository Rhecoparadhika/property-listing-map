{#-
    SILVER: one row per listing that has a detail page = its latest detail version,
    typed and conformed across sites (Rumah123 / 99.co / Lamudi attribute names).
    Incremental: only listings whose bronze detail rows changed are re-processed.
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
        ]
    )
}}

with changed as (

    select distinct source_name, listing_id
    from {{ ref('stg_raw_listing_details') }}
    {% if is_incremental() and not var('reprocess_all', false) %}
    where bronze_updated_at > (
        select coalesce(max(bronze_updated_at), '1900-01-01'::timestamptz) from {{ this }}
    )
    {% endif %}

),

versions as (

    select
        d.*,
        -- latest attempt (any status) -> is the listing still online?
        row_number() over (partition by d.source_name, d.listing_id
                           order by d.last_seen_at desc, d.raw_detail_id desc)             as attempt_rank,
        -- latest successful page -> content
        row_number() over (partition by d.source_name, d.listing_id
                           order by (d.http_status = 200) desc, d.last_seen_at desc,
                                    d.raw_detail_id desc)                                  as content_rank,
        count(*) over (partition by d.source_name, d.listing_id)                           as version_count,
        max(d.bronze_updated_at) over (partition by d.source_name, d.listing_id)           as max_bronze_updated_at
    from {{ ref('stg_raw_listing_details') }} d
    inner join changed c using (source_name, listing_id)

),

latest_attempt as (
    select source_name, listing_id, http_status as latest_http_status, last_seen_at as latest_attempt_at
    from versions where attempt_rank = 1
),

content as (

    select
        v.*,
        lower(v.attributes ->> 'property_type')                                  as attr_property_type,
        coalesce(lower({{ attr('v.attributes', ['kategori']) }}), '')            as attr_category,
        -- one lower-case blob of facilities + highlights for keyword flags
        lower(concat_ws(' | ',
            (select string_agg(value, ', ') from jsonb_array_elements_text(v.facilities)),
            {{ attr('v.attributes', ['residential_facilities']) }},
            {{ attr('v.attributes', ['room_facilities']) }},
            {{ attr('v.attributes', ['in_house_facilities']) }},
            {{ attr('v.attributes', ['sport_facilities']) }},
            {{ attr('v.attributes', ['unique_selling_points']) }},
            {{ attr('v.attributes', ['location_highlights']) }}
        ))                                                                       as facilities_text
    from versions v
    where v.content_rank = 1

),

typed as (

    select
        {{ surrogate_key(['c.source_name', 'c.listing_id']) }}                  as listing_sk,
        c.source_name,
        c.listing_id,
        c.record_hash                                                            as detail_record_hash,

        c.detail_title,
        c.description_full,
        coalesce(c.address_raw, c.district_raw)                                  as full_address,
        c.province_raw                                                           as detail_province,
        c.city_raw                                                               as detail_city,
        c.district_raw                                                           as detail_district,
        {{ valid_lat('c.latitude_raw::double precision', 'c.longitude_raw::double precision') }}  as latitude,
        {{ valid_lon('c.latitude_raw::double precision', 'c.longitude_raw::double precision') }}  as longitude,
        {{ iso_date('c.date_posted_raw') }}                                      as date_posted,
        {{ iso_date('c.date_modified_raw') }}                                    as date_modified,
        c.detail_price_raw,
        {{ parse_idr_price('c.detail_price_raw') }}                              as detail_price_idr,
        nullif(regexp_replace(c.old_price_raw, '[^0-9]', '', 'g'), '')::numeric  as old_price_idr,

        -- specification table (structured values entered by the advertiser)
        {{ extract_certificate("lower(" ~ attr('c.attributes', ['certification', 'certificate', 'sertifikat']) ~ ")") }}
                                                                                 as certificate,
        (select case when v between 450 and 200000 then v::int end
         from (select {{ parse_number(attr('c.attributes', ['electricity', 'daya_listrik', 'listrik'])) }} as v) x)
                                                                                 as electricity_va,
        {{ attr('c.attributes', ['floors', 'lantai', 'jumlah_lantai']) }}        as floors_raw,
        nullif(substring({{ attr('c.attributes', ['carports', 'carport']) }} from '([0-9]+)'), '')::int
                                                                                 as carport_count,
        nullif(substring({{ attr('c.attributes', ['garages', 'garasi']) }} from '([0-9]+)'), '')::int
                                                                                 as garage_count,
        nullif(substring({{ attr('c.attributes', ['maid_bedrooms', 'kamar_pembantu']) }} from '([0-9]+)'), '')::int
                                                                                 as maid_bedrooms,
        nullif(substring({{ attr('c.attributes', ['maid_bathrooms']) }} from '([0-9]+)'), '')::int
                                                                                 as maid_bathrooms,
        {{ extract_road_width_cars("('row jalan ' || lower(" ~ attr('c.attributes', ['road_width', 'lebar_jalan']) ~ "))") }}
                                                                                 as road_width_cars,
        {{ extract_road_width_m("('lebar jalan ' || lower(" ~ attr('c.attributes', ['road_width', 'lebar_jalan']) ~ "))") }}
                                                                                 as road_width_m,
        {{ extract_facing("('hadap ' || lower(" ~ attr('c.attributes', ['facing', 'hadap', 'building_orientation', 'orientasi_bangunan']) ~ "))") }}
                                                                                 as facing,
        {{ extract_furnishing("lower(concat_ws(' ', " ~ attr('c.attributes', ['furnishing', 'interior', 'kondisi_perabotan', 'perabot']) ~ ", c.facilities::text))") }}
                                                                                 as furnishing,
        {{ extract_water_source("lower(" ~ attr('c.attributes', ['water_source', 'sumber_air']) ~ ")") }}
                                                                                 as water_source,
        case lower(c.attributes ->> 'market_type')
            when 'primary' then 'Baru' when 'secondary' then 'Second'
        end                                                                      as market_type,
        {{ attr('c.attributes', ['conditions', 'kondisi']) }}                    as building_condition,
        (select case when v between 1900 and extract(year from now())::int + 5 then v end
         from (select nullif(substring({{ attr('c.attributes', ['building_year', 'year_built', 'tahun_dibangun']) }}
                                       from '((?:19|20)[0-9]{2})'), '')::int as v) x)
                                                                                 as building_year,
        nullif(substring({{ attr('c.attributes', ['renovation_year']) }} from '((?:19|20)[0-9]{2})'), '')::int
                                                                                 as renovation_year,
        {{ attr('c.attributes', ['view']) }}                                     as view,
        case when lower({{ attr('c.attributes', ['is_hook']) }}) in ('ya', 'true')
               or lower({{ attr('c.attributes', ['building_orientation', 'orientasi_bangunan']) }}) = 'hook'
             then true end                                                       as is_hook,
        {{ attr('c.attributes', ['payment_method']) }}                           as payment_method,
        case when lower({{ attr('c.attributes', ['payment_method']) }}) ~ '\m(kpr|kpa)\M' then true
             when lower({{ attr('c.attributes', ['payment_method']) }}) ~ 'cash' then false end
                                                                                 as kpr_available,
        case when lower({{ attr('c.attributes', ['is_negotiable']) }}) in ('ya', 'true')
               or (c.flags ->> 'is_negotiable')::boolean then true end           as is_negotiable,
        case when (c.flags ->> 'is_npl')::boolean or (c.flags ->> 'is_auction')::boolean
             then true end                                                       as is_auction,
        nullif(c.flags ->> 'r123_cross_post_origin_id', '')                     as cross_post_listing_id,
        case when c.facilities_text ~ '(kolam\s*renang|swimming\s*pool|private\s*pool)' then true end
                                                                                 as has_pool,
        case when c.facilities_text ~ '(one\s*gate|keamanan\s*24|security\s*24|cluster)' then true end
                                                                                 as is_gated_community,
        nullif(c.facilities_text, '')                                            as facilities_text,
        jsonb_array_length(c.poi)                                                as poi_count,
        c.attr_property_type,
        c.attr_category,

        -- crawl / lineage
        c.parser,
        c.http_status                                                            as content_http_status,
        a.latest_http_status,
        a.latest_http_status in (404, 410)                                       as is_removed,
        c.scraped_at                                                             as detail_scraped_at,
        a.latest_attempt_at,
        c.batch_id                                                               as detail_batch_id,
        c.object_key                                                             as detail_object_key,
        c.version_count,
        c.max_bronze_updated_at                                                  as bronze_updated_at

    from content c
    inner join latest_attempt a using (source_name, listing_id)

),

final as (

    select
        t.*,
        -- apartments: "lantai 12" is the unit's floor, not the number of storeys
        case when t.attr_property_type ~ 'apart|kondo' or t.attr_category ~ 'apart|kondo' then null
             else (select case when v between 1 and 6 then v end
                   from (select nullif(substring(t.floors_raw from '([0-9]+(?:[.,]5)?)'), '')::text as s) y,
                        lateral (select replace(y.s, ',', '.')::numeric as v) z)
        end                                                                      as floors,
        case when t.attr_property_type ~ 'apart|kondo' or t.attr_category ~ 'apart|kondo'
             then (select case when v between 1 and 99 then v end
                   from (select nullif(substring(t.floors_raw from '([0-9]+)'), '')::int as v) y)
        end                                                                      as unit_floor
    from typed t

)

select
    f.*,
    {% if is_incremental() %}
    coalesce(x.inserted_at, now())                                               as inserted_at,
    {% else %}
    now()                                                                        as inserted_at,
    {% endif %}
    now()                                                                        as updated_at,
    {{ audit_columns() }}
from final f
{% if is_incremental() %}
left join {{ this }} x on x.listing_sk = f.listing_sk
{% endif %}
