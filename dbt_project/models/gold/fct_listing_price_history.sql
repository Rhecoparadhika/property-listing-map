{#- Price changes per listing, from the SCD2 snapshot. -#}
with history as (

    select
        listing_sk,
        source_name,
        listing_id,
        listing_type,
        price_idr,
        dbt_valid_from                                                    as valid_from,
        dbt_valid_to                                                      as valid_to,
        (dbt_valid_to is null)                                            as is_current,
        lag(price_idr) over (partition by listing_sk order by dbt_valid_from) as previous_price_idr
    from {{ ref('snp_listing_price') }}

)

select
    {{ surrogate_key(['listing_sk', 'valid_from']) }}                     as price_history_sk,
    h.*,
    price_idr - previous_price_idr                                        as price_change_idr,
    case when previous_price_idr > 0
         then round((price_idr - previous_price_idr) / previous_price_idr * 100, 2)
    end                                                                   as price_change_pct,
    {{ audit_columns() }}
from history h
