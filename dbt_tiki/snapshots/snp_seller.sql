{% snapshot snp_seller %}

{{
    config(
        target_schema=env_var('BQ_DATASET_PREFIX', 'tiki_dev') ~ '_intermediate',
        unique_key='seller_id',
        strategy='check',
        check_cols=[
            'seller_type',
            'tiki_verified',
            'seller_group',
        ],
    )
}}

select
    seller_id,
    seller_type,
    tiki_verified,
    seller_group,
    crawled_at,
    snapshot_date
from {{ ref('stg_listings') }}
where seller_id is not null
qualify row_number() over (partition by seller_id order by crawled_at desc) = 1

{% endsnapshot %}
