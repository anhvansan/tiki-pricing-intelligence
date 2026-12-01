with source_listings as (
    select
        product_id,
        seller_product_id,
        nullif(trim(sku), '') as sku,
        nullif(trim(master_product_sku), '') as master_product_sku,
        nullif(trim(name), '') as name,
        nullif(trim(brand_name), '') as brand_name,
        nullif(trim(category_id), '') as category_id,
        nullif(trim(primary_category_path), '') as primary_category_path,
        price,
        original_price,
        discount_rate,
        is_flash_deal,
        quantity_sold_value,
        rating_average,
        review_count,
        availability,
        position,
        is_ad,
        seller_id,
        nullif(trim(seller_type), '') as seller_type,
        coalesce(tiki_verified, false) as tiki_verified,
        nullif(trim(origin), '') as origin,
        nullif(trim(sort_mode), '') as sort_mode,
        crawled_at,
        snapshot_date,
        nullif(trim(run_slot), '') as run_slot,
        nullif(trim(request_id), '') as request_id,
        price_promo_hash
    from {{ source('tiki_raw', 'raw_listings') }}
),

enriched as (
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
        -- ADR-004: Tiki Public Listing API returns list_price = 0 across 100% of rows;
        -- use original_price as the reference list price.
        original_price,
        discount_rate,
        safe_divide(original_price - price, original_price) as discount_depth,
        (original_price <= 0 or price > original_price) as is_price_anomaly_raw,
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
        -- ADR-004: seller_type is 100% null on listing API; classify via seller_id & tiki_verified.
        case
            when seller_id = 1 then 'Tiki Trading'
            when tiki_verified then 'Verified Store'
            else 'Marketplace'
        end as seller_group,
        -- ADR-004: categories 1815, 1520, 1846, 1883 are truncated at Top 1,000 (max_pages = 25),
        -- so missingness on a later snapshot maps to DROPPED_OUT_OF_TOP_N rather than OUT_OF_STOCK.
        (category_id in ('1815', '1520', '1846', '1883')) as is_top_n_truncated_category,
        origin,
        sort_mode,
        crawled_at,
        snapshot_date,
        run_slot,
        request_id,
        price_promo_hash
    from source_listings
)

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
    request_id,
    price_promo_hash
from enriched
