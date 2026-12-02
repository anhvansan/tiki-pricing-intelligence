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

with daily_closing as (
    select
        product_id,
        seller_product_id,
        sku,
        master_product_sku,
        name,
        brand_name,
        category_id,
        primary_category_path,
        price,
        original_price,
        discount_rate,
        discount_depth,
        is_price_anomaly_raw,
        is_flash_deal,
        quantity_sold_value,
        rating_average,
        review_count,
        availability,
        position,
        is_ad,
        seller_id,
        seller_type,
        tiki_verified,
        seller_group,
        is_top_n_truncated_category,
        origin,
        sort_mode,
        crawled_at,
        snapshot_date,
        run_slot,
        price_promo_hash
    from {{ ref('stg_listings') }}
    qualify row_number() over (
        partition by product_id, snapshot_date
        order by crawled_at desc, category_id asc, position asc
    ) = 1
),

with_lag_and_window as (
    select
        *,
        lag(quantity_sold_value) over (
            partition by product_id
            order by snapshot_date
        ) as prev_quantity_sold,
        lag(snapshot_date) over (
            partition by product_id
            order by snapshot_date
        ) as prev_snapshot_date,
        avg(price) over (
            partition by product_id
            order by unix_date(snapshot_date)
            range between 30 preceding and 1 preceding
        ) as price_mean_30d,
        stddev(price) over (
            partition by product_id
            order by unix_date(snapshot_date)
            range between 30 preceding and 1 preceding
        ) as price_std_30d
    from daily_closing
),

reference_30d as (
    select
        a.product_id,
        a.snapshot_date,
        count(b.snapshot_date) as history_days_count,
        if(
            count(b.snapshot_date) > 0,
            cast(approx_quantiles(b.price, 2)[safe_offset(1)] as int64),
            null
        ) as reference_price_30d
    from daily_closing as a
    left join daily_closing as b
        on a.product_id = b.product_id
        and b.snapshot_date between date_sub(a.snapshot_date, interval 30 day)
            and date_sub(a.snapshot_date, interval 1 day)
    group by a.product_id, a.snapshot_date
)

select
    w.product_id,
    w.seller_product_id,
    w.sku,
    w.master_product_sku,
    w.name,
    w.brand_name,
    w.category_id,
    w.primary_category_path,
    w.price,
    w.original_price,
    w.discount_rate,
    w.discount_depth,
    w.is_price_anomaly_raw,
    w.is_flash_deal,
    w.quantity_sold_value,
    w.prev_quantity_sold,
    w.prev_snapshot_date,
    date_diff(w.snapshot_date, w.prev_snapshot_date, day) as gap_days,
    case
        when w.quantity_sold_value is null or w.prev_quantity_sold is null then null
        when date_diff(w.snapshot_date, w.prev_snapshot_date, day) != 1 then null
        when w.quantity_sold_value < w.prev_quantity_sold then null
        else w.quantity_sold_value - w.prev_quantity_sold
    end as daily_units_sold,
    (
        w.quantity_sold_value is not null
        and w.prev_quantity_sold is not null
        and w.quantity_sold_value < w.prev_quantity_sold
    ) as is_sales_anomaly,
    w.rating_average,
    w.review_count,
    w.availability,
    w.position,
    w.is_ad,
    w.seller_id,
    w.seller_type,
    w.tiki_verified,
    w.seller_group,
    w.is_top_n_truncated_category,
    w.origin,
    w.sort_mode,
    w.crawled_at,
    w.snapshot_date,
    w.run_slot,
    w.price_promo_hash,
    w.price_mean_30d,
    w.price_std_30d,
    safe_divide(w.price - w.price_mean_30d, w.price_std_30d) as price_zscore_30d,
    r.reference_price_30d,
    r.history_days_count,
    (r.history_days_count >= 14) as has_sufficient_history
from with_lag_and_window as w
inner join reference_30d as r
    on w.product_id = r.product_id
    and w.snapshot_date = r.snapshot_date
