{{
    config(
        materialized='table',
        cluster_by=["seller_group"],
    )
}}

select
    dbt_scd_id as seller_sk,
    seller_id,
    seller_type,
    tiki_verified,
    seller_group,
    crawled_at as last_observed_crawled_at,
    snapshot_date as last_observed_snapshot_date,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current
from {{ ref('snp_seller') }}
