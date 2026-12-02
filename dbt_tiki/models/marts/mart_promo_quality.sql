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
    name,
    brand_name,
    category_id,
    seller_id,
    seller_group,
    snapshot_date,
    price,
    original_price,
    discount_rate,
    discount_depth,
    (discount_depth >= 0.10) as is_promo_listed,
    is_flash_deal,
    reference_price_30d,
    history_days_count,
    has_sufficient_history,
    safe_divide(price, reference_price_30d) as price_to_ref_ratio,
    safe_divide(original_price, reference_price_30d) as original_to_ref_ratio,
    -- Metric Catalog Section 2.2:
    -- Require >= 14 days of history; return NULL when insufficient history.
    case
        when not has_sufficient_history or reference_price_30d is null or reference_price_30d <= 0
            then cast(null as bool)
        else (
            discount_depth >= 0.10
            and price >= 0.95 * reference_price_30d
            and original_price > 1.10 * reference_price_30d
        )
    end as is_fake_promo
from {{ ref('int_daily_product_metrics') }}
