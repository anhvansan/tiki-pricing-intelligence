{{
    config(
        materialized='table',
        partition_by={
            "field": "snapshot_date",
            "data_type": "date",
            "granularity": "day",
        },
        cluster_by=["category_id", "brand_name"],
    )
}}

select
    product_id,
    seller_product_id,
    sku,
    master_product_sku,
    name,
    brand_name,
    category_id,
    primary_category_path,
    seller_id,
    seller_group,
    snapshot_date,
    crawled_at,
    run_slot,
    price,
    original_price,
    discount_rate,
    discount_depth,
    is_price_anomaly_raw,
    is_flash_deal,
    quantity_sold_value,
    gap_days,
    daily_units_sold,
    is_sales_anomaly,
    rating_average,
    review_count,
    availability,
    position,
    is_ad,
    price_mean_30d,
    price_std_30d,
    price_zscore_30d,
    (
        has_sufficient_history
        and price_zscore_30d is not null
        and price_zscore_30d < -2.5
    ) as is_pricing_error_anomaly,
    reference_price_30d,
    history_days_count,
    has_sufficient_history,
    price_promo_hash
from {{ ref('int_daily_product_metrics') }}
