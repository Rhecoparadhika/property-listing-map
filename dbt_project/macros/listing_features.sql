{#-
    Features extracted from the free text of a listing (title | description | card
    attributes | card text), lower-cased and passed in as `t`.
    Convention: NULL = "not mentioned in the ad", never "the property does not have it".
-#}

{#- PLN electricity in VA: "listrik 2.200 VA", "daya 1300 watt", "2200w" -> 2200 -#}
{% macro extract_electricity_va(t) -%}
(
    select case when v between 450 and 200000 then v::int end
    from (select {{ parse_number("coalesce(
            substring(" ~ t ~ " from '(?:listrik|daya)\\s*(?:pln\\s*)?[:=]?\\s*([0-9][0-9.,]*)\\s*(?:watt|va|w)?\\M'),
            substring(" ~ t ~ " from '\\m([0-9][0-9.,]*)\\s*(?:watt|va)\\M'))") }} as v) x
)
{%- endmacro %}

{#- Land title. First match wins in this order (strata before SHM: "SHM SRS") -#}
{% macro extract_certificate(t) -%}
case
    when {{ t }} ~ '(\mshm\s*-?\s*srs\M|\mshmsrs\M|strata\s*title|sertifikat\s*strata)' then 'Strata Title'
    when {{ t }} ~ '(\mshm\M|hak\s+milik)'                                        then 'SHM'
    when {{ t }} ~ '(\mshgb\M|\mhgb\M|hak\s+guna\s+bangunan)'                     then 'HGB'
    when {{ t }} ~ 'hak\s+pakai'                                                 then 'Hak Pakai'
    when {{ t }} ~ '\mppjb\M'                                                    then 'PPJB'
    when {{ t }} ~ '\majb\M'                                                     then 'AJB'
    when {{ t }} ~ '(\mgirik\M|\mpetok\M|\mle?tter\s*c\M)'                       then 'Girik/Letter C'
end
{%- endmacro %}

{% macro extract_building_permit(t) -%}
case when {{ t }} ~ '\m(imb|pbg)\M' then true end
{%- endmacro %}

{#- Number of storeys of a house: "2 lantai", "1,5 lantai", "lantai: 2", "dua lantai" -#}
{% macro extract_floors(t) -%}
(
    select case when v between 1 and 6 then v end
    from (select replace(coalesce(
            substring({{ t }} from '\m([1-6](?:[.,]5)?)\s*lantai\M'),
            substring({{ t }} from '(?:jumlah\s*)?lantai\s*[:=]\s*([1-6](?:[.,]5)?)\M'),
            case
                when {{ t }} ~ '\msatu\s+lantai\M'  then '1'
                when {{ t }} ~ '\mdua\s+lantai\M'   then '2'
                when {{ t }} ~ '\mtiga\s+lantai\M'  then '3'
                when {{ t }} ~ '\mempat\s+lantai\M' then '4'
            end
         ), ',', '.')::numeric as v) x
)
{%- endmacro %}

{#- Floor of an apartment unit: "lantai 12", "floor 7" -#}
{% macro extract_unit_floor(t) -%}
(
    select case when v between 1 and 99 then v end
    from (select coalesce(
            substring({{ t }} from '\mlantai\s*:?\s*([0-9]{1,2})\M'),
            substring({{ t }} from '\mfloor\s*:?\s*([0-9]{1,2})\M'),
            substring({{ t }} from '\m([0-9]{1,2})(?:st|nd|rd|th)\s+floor\M')
         )::int as v) x
)
{%- endmacro %}

{#- Number of cars: card icon ("1", "2 + 2"), else "carport 2 mobil" / "garasi: 1" / "2 carport" -#}
{% macro extract_carport_count(carports_raw, t) -%}
(
    select case when v between 0 and 20 then v end
    from (select coalesce(
            {{ parse_room_count(carports_raw) }},
            substring({{ t }} from '(?:carport|car\s*port|garasi|garage)\s*[:=]?\s*([0-9]{1,2})\M')::int,
            substring({{ t }} from '\m([0-9]{1,2})\s*(?:carport|car\s*port|garasi)\M')::int
         ) as v) x
)
{%- endmacro %}

{% macro extract_has_carport(carports_raw, t) -%}
case when {{ carports_raw }} is not null
       or {{ t }} ~ '(carport|car\s*port|garasi|garage|car_park)' then true end
{%- endmacro %}

{% macro extract_furnishing(t) -%}
case
    when {{ t }} ~ 'semi[\s-]*furnish'                                            then 'Semi Furnished'
    when {{ t }} ~ '(\mun[\s-]*furnish|non[\s-]*furnish|\mkosongan\M|tanpa\s*perabot)' then 'Unfurnished'
    when {{ t }} ~ '(furnish|full\s*furniture|full\s*perabot)'                   then 'Full Furnished'
end
{%- endmacro %}

{#- Direction the house faces: "hadap rumah: utara", "menghadap timur", "arah: barat" -#}
{% macro extract_facing(t) -%}
initcap(regexp_replace(substring({{ t }} from
    '(?:hadap|menghadap|arah)(?:\s*(?:rumah|bangunan))?\s*[:=]?\s*(timur\s*laut|barat\s*laut|tenggara|barat\s*daya|utara|selatan|timur|barat)\M'
), '\s+', ' ', 'g'))
{%- endmacro %}

{% macro extract_water_source(t) -%}
case
    when {{ t }} ~ '(\mpdam\M|\mpam\M(?!\s*token))' and {{ t }} ~ '(sumur|air\s*tanah|jet\s*pump)' then 'PDAM + Sumur'
    when {{ t }} ~ '(\mpdam\M|\mpam\M(?!\s*token))'                                            then 'PDAM'
    when {{ t }} ~ '(sumur|air\s*tanah|jet\s*pump)'                                            then 'Sumur/Air Tanah'
end
{%- endmacro %}

{#- Bank / auction-house listings ("Rumah Siap Lelang", agent "PT Balai Lelang ...") -#}
{% macro extract_is_auction(t, agent) -%}
case when {{ t }} ~ '\mlelang\M' or lower(coalesce({{ agent }}, '')) ~ '\mlelang\M' then true end
{%- endmacro %}

{% macro extract_kpr_available(t) -%}
case
    when {{ t }} ~ '(tidak\s*(bisa|melayani|menerima)\s*kpr|non[\s-]*kpr|tanpa\s*kpr|cash\s*only|hanya\s*cash|cash\s*keras)' then false
    when {{ t }} ~ '\mkpr\M' then true
end
{%- endmacro %}

{% macro extract_is_negotiable(t) -%}
case
    when {{ t }} ~ '(tanpa\s*nego|no\s*nego|tidak\s*(bisa\s*)?nego|harga\s*mati|fix\s*price|harga\s*pas)' then false
    when {{ t }} ~ '\mnego' then true
end
{%- endmacro %}

{% macro extract_has_pool(t) -%}
case when {{ t }} ~ '(kolam\s*renang|swimming\s*pool|private\s*pool|\mpool\M)' then true end
{%- endmacro %}

{% macro extract_is_gated(t) -%}
case when {{ t }} ~ '(one\s*gate|\mcluster\M|security\s*24|keamanan\s*24|satpam\s*24|gated)' then true end
{%- endmacro %}

{% macro extract_condition(t) -%}
case
    when {{ t }} ~ '\m(second|seken|bekas)\M'                                                 then 'Second'
    when {{ t }} ~ '(\m(inden|indent)\M|on\s*progress|pre[\s-]*launch)'                       then 'Inden'
    when {{ t }} ~ '((rumah|bangunan|unit|hunian)\s+baru\M|brand\s*new|baru\s*(gress|gres|jadi))' then 'Baru'
end
{%- endmacro %}

{#- "Diperbarui 12/10/2026" -> date ; "Diperbarui 3 minggu yang lalu" -> scraped date - 3 weeks -#}
{% macro parse_listing_updated_date(col, scraped_at) -%}
(
    select case
        when d ~ '\m[0-9]{1,2}/(0?[1-9]|1[0-2])/20[0-9]{2}\M'
            then to_date(substring(d from '\m([0-9]{1,2}/[0-9]{1,2}/20[0-9]{2})\M'), 'DD/MM/YYYY')
        when d ~ '\mkemarin\M' then local_day - 1
        when d ~ '(hari\s*ini|baru\s*saja|\m(detik|menit|jam)\M)' then local_day
        when d ~ '[0-9]+\s*(hari|minggu|bulan|tahun)' then (
            local_day - (
                substring(d from '([0-9]+)\s*(?:hari|minggu|bulan|tahun)') || ' ' ||
                case substring(d from '[0-9]+\s*(hari|minggu|bulan|tahun)')
                    when 'hari' then 'days' when 'minggu' then 'weeks'
                    when 'bulan' then 'months' else 'years' end
            )::interval
        )::date
    end
    -- "... yang lalu oleh <agent name>": ignore the agent name
    from (select split_part(lower({{ col }}), ' oleh ', 1) as d,
                 ({{ scraped_at }} at time zone '{{ var("timezone") }}')::date as local_day) x
)
{%- endmacro %}


{#- ======================= detail pages / nearby / quality ======================= -#}

{#- First non-empty attribute among several site-specific keys: attr('attributes', ['electricity', 'daya_listrik']) -#}
{% macro attr(col, keys) -%}
coalesce({% for k in keys %}nullif(nullif(trim({{ col }} ->> '{{ k }}'), ''), '-'){% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro %}

{#- Road in front of the house: "3 Mobil" / "row jalan 2 mobil" -> 3 ; "lebar jalan 6 m" -> metres -#}
{% macro extract_road_width_cars(t) -%}
(
    select case when v between 1 and 8 then v end
    from (select coalesce(
            substring({{ t }} from '(?:row|lebar|akses)\s*jalan\s*[:=]?\s*(?:±|\+-)?\s*([1-8])\s*(?:mobil|mbl)\M'),
            substring({{ t }} from '\mjalan\s*(?:depan\s*)?(?:muat\s*)?([1-8])\s*(?:mobil|mbl)\M'),
            substring({{ t }} from '\m([1-8])\s*(?:mobil|mbl)\s*(?:papasan|simpangan|berpapasan)')
         )::int as v) x
)
{%- endmacro %}

{% macro extract_road_width_m(t) -%}
(
    select case when v between 1 and 60 then v end
    from (select replace(substring({{ t }} from
            '(?:row|lebar)\s*jalan\s*[:=]?\s*(?:±|\+-)?\s*([0-9]{1,2}(?:[.,][0-9])?)\s*(?:m|meter|mtr)\M'
         ), ',', '.')::numeric as v) x
)
{%- endmacro %}

{#- Nearby place category -> group (works for 99.co, Rumah123 and Lamudi names) -#}
{% macro poi_group(category) -%}
case
    when lower({{ category }}) ~ '(station|stasiun|krl|mrt|lrt|brt|subway|terminal|halte|bus|transport|bandara|airport)' then 'transport'
    when lower({{ category }}) ~ '(\mtol\M|toll)'                                                       then 'toll'
    when lower({{ category }}) ~ '(school|sekolah|nursery|universit|kampus|college|pendidikan|education)'  then 'education'
    when lower({{ category }}) ~ '(hospital|health|kesehatan|klinik|clinic|rumah sakit|puskesmas)'        then 'healthcare'
    when lower({{ category }}) ~ '(mall|market|pasar|perbelanjaan|belanja|shopping|supermarket)'          then 'shopping'
    when lower({{ category }}) ~ '(park|taman|rekreasi|leisure|monument|exhibition)'                      then 'leisure'
    when lower({{ category }}) ~ '(church|mosque|masjid|gereja|temple|pura|vihara|worship)'               then 'worship'
    else 'other'
end
{%- endmacro %}

{#- "dekat ..." mentions in the ad text -> boolean (NULL = not mentioned) -#}
{% macro near_flag(t, pattern) -%}
case when {{ t }} ~ '{{ pattern }}' then true end
{%- endmacro %}

{#- GPS inside Indonesia's bounding box and not the "lat = long" glitch -#}
{% macro valid_lat(lat, lon) -%}
case when {{ lat }} between -11.5 and 6.5 and {{ lon }} between 94 and 141.5 and {{ lat }} <> {{ lon }}
     then round({{ lat }}::numeric, 6) end
{%- endmacro %}
{% macro valid_lon(lat, lon) -%}
case when {{ lat }} between -11.5 and 6.5 and {{ lon }} between 94 and 141.5 and {{ lat }} <> {{ lon }}
     then round({{ lon }}::numeric, 6) end
{%- endmacro %}

{#- ISO date/datetime text -> date -#}
{% macro iso_date(col) -%}
case when {{ col }} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}' then substring({{ col }} from 1 for 10)::date end
{%- endmacro %}
