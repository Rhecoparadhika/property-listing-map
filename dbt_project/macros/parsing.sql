{#-
    Parsing helpers for Indonesian property listings (PostgreSQL regex).
    All return NULL when nothing can be parsed.
-#}

{#- "Rp 1,5 Miliar" | "Rp 850 Juta" | "Rp 1.250.000.000" | "Rp 15 jt/bulan" -> numeric IDR -#}
{% macro parse_idr_price(col) -%}
(
    case
        when {{ col }} is null or {{ col }} !~ '[0-9]' then null
        when lower({{ col }}) ~ '[0-9]\s*(triliun|t)\M'
            then {{ _first_decimal(col) }} * 1000000000000
        when lower({{ col }}) ~ '[0-9]\s*(miliar|milyar|m)\M'
            then {{ _first_decimal(col) }} * 1000000000
        when lower({{ col }}) ~ '[0-9]\s*(juta|jt)\M'
            then {{ _first_decimal(col) }} * 1000000
        when lower({{ col }}) ~ '[0-9]\s*(ribu|rb|k)\M'
            then {{ _first_decimal(col) }} * 1000
        else nullif(regexp_replace(split_part({{ col }}, ',', 1), '[^0-9]', '', 'g'), '')::numeric
    end
)
{%- endmacro %}

{#- First number in a string, decimal comma or dot: "1,5" -> 1.5 ; "2.75" -> 2.75 -#}
{% macro _first_decimal(col) -%}
replace(substring({{ col }} from '([0-9]+(?:[.,][0-9]+)?)'), ',', '.')::numeric
{%- endmacro %}

{#- Area / generic number: "1.200 m²" -> 1200 ; "120,5" -> 120.5 ; "90" -> 90 -#}
{% macro parse_number(col) -%}
(
    case
        when substring({{ col }} from '([0-9]+(?:[.,][0-9]+)*)') ~ '^[0-9]{1,3}(\.[0-9]{3})+$'
            then replace(substring({{ col }} from '([0-9]+(?:[.,][0-9]+)*)'), '.', '')::numeric
        else {{ _first_decimal(col) }}
    end
)
{%- endmacro %}

{#- Integer next to a keyword, e.g. "3 KT" or "KT: 3" (keywords = regex alternation) -#}
{% macro extract_count(col, keywords) -%}
coalesce(
    substring(lower({{ col }}) from '([0-9]{1,2})\s*(?:{{ keywords }})\M'),
    substring(lower({{ col }}) from '\m(?:{{ keywords }})\s*:?\s*([0-9]{1,2})\M')
)::int
{%- endmacro %}

{#- Area next to a keyword + unit, e.g. "LT 120 m²" / "Luas Tanah: 120 m2".
    The unit is required: "lt" also means "lantai" (floor) in free text ("Rumah 2 Lt").
    Plot dimensions ("luas tanah 9 m x 17 m") are rejected via the (?!\s*x) lookahead. -#}
{% macro extract_area(col, keywords) -%}
{{ parse_number("substring(lower(" ~ col ~ ") from '\\m(?:" ~ keywords ~ ")\\s*:?\\s*([0-9][0-9.,]*)\\s*(?:m2|m²|m\\M|meter)(?!\\s*x)')") }}
{%- endmacro %}

{#- "Rp 1,2 M" or similar price snippet inside free text -#}
{% macro extract_price_text(col) -%}
substring({{ col }} from '(Rp\.?\s*[0-9][0-9.,]*\s*(?:Triliun|Miliar|Milyar|M|Juta|Jt|Ribu|Rb)?)')
{%- endmacro %}

{#- Surrogate key -#}
{% macro surrogate_key(cols) -%}
md5({% for c in cols %}coalesce(cast({{ c }} as text), '~'){% if not loop.last %} || '|' || {% endif %}{% endfor %})
{%- endmacro %}

{#- Audit columns added to every silver/gold model -#}
{% macro audit_columns() -%}
    now()                     as dbt_loaded_at,
    '{{ invocation_id }}'     as dbt_invocation_id
{%- endmacro %}

{#- Lower-case regex matching an Indonesian province name (used to detect a trailing province in a location) -#}
{% macro province_regex() -%}
'^(dki jakarta|daerah khusus ibukota jakarta|daerah khusus jakarta|jakarta raya|jawa barat|jawa tengah|jawa timur|banten|bali|di yogyakarta|daerah istimewa yogyakarta|aceh|sumatera utara|sumatera barat|sumatera selatan|riau|kepulauan riau|jambi|bengkulu|lampung|(kepulauan )?bangka belitung|kalimantan (barat|tengah|selatan|timur|utara)|sulawesi (utara|tengah|selatan|tenggara|barat)|gorontalo|nusa tenggara (barat|timur)|maluku( utara)?|papua.*)$'
{%- endmacro %}

{#- n-th comma separated part of a string counted from the END (1 = last) -#}
{% macro nth_from_end(col, n) -%}
nullif(trim(reverse(split_part(reverse({{ col }}), ',', {{ n }}))), '')
{%- endmacro %}

{#- Room count: "3" -> 3 ; "6 + 2" (main + extra rooms) -> 8 ;
    implausible values (e.g. "93 m²" picked from the wrong slot) -> NULL -#}
{% macro parse_room_count(col) -%}
(
    case when substring({{ col }} from '([0-9]+)')::int <= {{ var('max_valid_rooms') }}
              and lower({{ col }}) !~ '(m2|m²|\ml[tb]\M)'  -- an area landed in the room slot
         then substring({{ col }} from '([0-9]+)')::int
              + coalesce(substring({{ col }} from '[0-9]\s*\+\s*([0-9]{1,2})')::int, 0)
    end
)
{%- endmacro %}
