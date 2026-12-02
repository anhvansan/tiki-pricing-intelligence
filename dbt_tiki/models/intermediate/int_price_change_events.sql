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

with lagged_prices as (
    select
        product_id,
        name,
        brand_name,
        category_id,
        seller_id,
        seller_group,
        snapshot_date,
        price as new_price,
        original_price,
        discount_depth,
        lag(price) over (
            partition by product_id
            order by snapshot_date
        ) as prev_price,
        lag(snapshot_date) over (
            partition by product_id
            order by snapshot_date
        ) as prev_snapshot_date
    from {{ ref('int_daily_product_metrics') }}
)

select
    product_id,
    name,
    brand_name,
    category_id,
    seller_id,
    seller_group,
    snapshot_date,
    prev_snapshot_date,
    date_diff(snapshot_date, prev_snapshot_date, day) as gap_days,
    prev_price,
    new_price,
    new_price - prev_price as price_change_vnd,
    safe_divide(new_price - prev_price, prev_price) as price_change_pct,
    case
        when new_price > prev_price then 'UP'
        when new_price < prev_price then 'DOWN'
    end as direction,
    original_price,
    discount_depth
from lagged_prices
where prev_price is not null
  and new_price != prev_price
