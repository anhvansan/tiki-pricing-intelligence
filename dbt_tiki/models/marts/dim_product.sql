{{
    config(
        materialized='table',
        cluster_by=["category_id", "brand_name"],
    )
}}

with snapshot_enriched as (
    select
        dbt_scd_id as product_sk,
        product_id,
        name,
        brand_name,
        category_id,
        primary_category_path,
        origin,
        availability,
        is_top_n_truncated_category,
        crawled_at as last_observed_crawled_at,
        snapshot_date as last_observed_snapshot_date,
        dbt_valid_from as valid_from,
        dbt_valid_to as valid_to,
        (dbt_valid_to is null) as is_current,
        row_number() over (
            partition by product_id
            order by dbt_valid_from desc
        ) = 1 as is_latest_record,
        count(*) over (partition by product_id) as version_count,
        min(snapshot_date) over () as first_global_snapshot_date,
        max(snapshot_date) over () as latest_global_snapshot_date
    from {{ ref('snp_product') }}
)

select
    product_sk,
    product_id,
    name,
    brand_name,
    category_id,
    primary_category_path,
    origin,
    availability,
    is_top_n_truncated_category,
    last_observed_crawled_at,
    last_observed_snapshot_date,
    valid_from,
    valid_to,
    is_current,
    -- ADR-004: Missingness in Top-1,000 truncated categories (1815, 1520, 1846, 1883)
    -- means the SKU dropped outside max_pages = 25, NOT necessarily out of stock.
    case
        when not is_latest_record then 'HISTORICAL'
        when valid_to is not null and is_top_n_truncated_category then 'DROPPED_OUT_OF_TOP_N'
        when valid_to is not null then 'OUT_OF_STOCK'
        when not availability then 'OUT_OF_STOCK'
        when version_count = 1
            and last_observed_snapshot_date = latest_global_snapshot_date
            and latest_global_snapshot_date > first_global_snapshot_date
            then 'NEW'
        else 'ACTIVE'
    end as lifecycle_status
from snapshot_enriched
