{{
    config(
        materialized='table',
        cluster_by=["category_id", "brand_name"],
    )
}}

with promo_days as (
    select
        product_id,
        name,
        brand_name,
        category_id,
        seller_group,
        snapshot_date,
        discount_depth,
        case
            when is_sales_anomaly or not availability then null
            else daily_units_sold
        end as clean_daily_units_sold,
        date_sub(
            snapshot_date,
            interval row_number() over (
                partition by product_id
                order by snapshot_date
            ) day
        ) as island_group
    from {{ ref('int_daily_product_metrics') }}
    where discount_depth >= 0.05
),

numbered_promo_days as (
    select
        *,
        row_number() over (
            partition by product_id, island_group
            order by snapshot_date
        ) as promo_day_num
    from promo_days
),

aggregated_periods as (
    select
        product_id,
        any_value(name) as name,
        any_value(brand_name) as brand_name,
        any_value(category_id) as category_id,
        any_value(seller_group) as seller_group,
        min(snapshot_date) as promo_start_date,
        max(snapshot_date) as promo_end_date,
        date_diff(max(snapshot_date), min(snapshot_date), day) + 1 as duration_days,
        count(*) as observed_promo_days,
        avg(discount_depth) as avg_discount_depth,
        max(discount_depth) as max_discount_depth,
        avg(if(promo_day_num <= 3, clean_daily_units_sold, null)) as avg_daily_units_day1_3,
        avg(if(promo_day_num >= 4, clean_daily_units_sold, null)) as avg_daily_units_day4_plus
    from numbered_promo_days
    group by product_id, island_group
)

select
    product_id,
    name,
    brand_name,
    category_id,
    seller_group,
    promo_start_date,
    promo_end_date,
    duration_days,
    observed_promo_days,
    avg_discount_depth,
    max_discount_depth,
    avg_daily_units_day1_3,
    avg_daily_units_day4_plus,
    safe_divide(
        avg_daily_units_day4_plus - avg_daily_units_day1_3,
        avg_daily_units_day1_3
    ) as promo_fatigue_slope,
    (
        duration_days >= 5
        and avg_daily_units_day1_3 > 0
        and safe_divide(
            avg_daily_units_day4_plus - avg_daily_units_day1_3,
            avg_daily_units_day1_3
        ) < -0.30
    ) as is_fatigued
from aggregated_periods
