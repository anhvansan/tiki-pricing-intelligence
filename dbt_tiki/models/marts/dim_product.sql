{{
    config(
        materialized='table',
        cluster_by=["category_id", "brand_name"],
    )
}}

with global_dates as (
    select
        min(snapshot_date) as first_global_snapshot_date,
        max(snapshot_date) as latest_global_snapshot_date
    from {{ ref('stg_listings') }}
),

product_seen_dates as (
    select
        product_id,
        min(snapshot_date) as first_seen_date,
        max(snapshot_date) as last_seen_date
    from {{ ref('int_daily_product_metrics') }}
    group by product_id
),

snapshot_enriched as (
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
        crawled_at as version_crawled_at,
        snapshot_date as version_snapshot_date,
        dbt_valid_from as valid_from,
        dbt_valid_to as valid_to,
        (dbt_valid_to is null) as is_current,
        row_number() over (
            partition by product_id
            order by dbt_valid_from desc
        ) = 1 as is_latest_record
    from {{ ref('snp_product') }}
)

select
    s.product_sk,
    s.product_id,
    s.name,
    s.brand_name,
    s.category_id,
    s.primary_category_path,
    s.origin,
    s.availability,
    s.is_top_n_truncated_category,
    f.first_seen_date,
    f.last_seen_date,
    s.version_crawled_at,
    s.version_snapshot_date,
    s.valid_from,
    s.valid_to,
    s.is_current,
    -- ADR-004: Missingness in Top-1,000 truncated categories (1815, 1520, 1846, 1883)
    -- means the SKU dropped outside max_pages = 25, NOT necessarily out of stock.
    case
        when not s.is_latest_record then 'HISTORICAL'
        when s.valid_to is not null and s.is_top_n_truncated_category then 'DROPPED_OUT_OF_TOP_N'
        when s.valid_to is not null then 'OUT_OF_STOCK'
        when not s.availability then 'OUT_OF_STOCK'
        when f.first_seen_date >= date_sub(g.latest_global_snapshot_date, interval 7 day)
            and f.first_seen_date > g.first_global_snapshot_date
            then 'NEW'
        else 'ACTIVE'
    end as lifecycle_status
from snapshot_enriched as s
left join product_seen_dates as f
    on s.product_id = f.product_id
cross join global_dates as g
