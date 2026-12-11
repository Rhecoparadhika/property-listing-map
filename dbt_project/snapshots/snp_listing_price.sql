{#- SCD type 2 history of price / title changes per listing (silver). -#}
{% snapshot snp_listing_price %}

{{
    config(
        target_schema='silver',
        unique_key='listing_sk',
        strategy='check',
        check_cols=['price_idr', 'title', 'listing_type'],
        invalidate_hard_deletes=False
    )
}}

select
    listing_sk,
    source_name,
    listing_id,
    title,
    listing_type,
    property_type,
    price_idr,
    last_seen_at,
    updated_at
from {{ ref('slv_listings') }}

{% endsnapshot %}
