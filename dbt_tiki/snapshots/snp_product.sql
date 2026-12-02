{% snapshot snp_product %}

{{
    config(
        target_schema=env_var('BQ_DATASET_PREFIX', 'tiki_dev') ~ '_intermediate',
        unique_key='product_id',
        strategy='check',
        check_cols=[
            'name',
            'brand_name',
            'primary_category_path',
            'origin',
            'availability',
            'is_top_n_truncated_category',
        ],
        invalidate_hard_deletes=True,
    )
}}

-- ADR-004 lifecycle semantics for downstream `dim_product`:
-- When `dbt_valid_to IS NOT NULL` on the latest row (no longer observed in current crawl):
--   * If `is_top_n_truncated_category = TRUE` (categories 1815, 1520, 1846, 1883, max_pages = 25 / Top 1,000),
--     classify lifecycle status as `DROPPED_OUT_OF_TOP_N` (do NOT assume `OUT_OF_STOCK`).
--   * Otherwise (`1789`, 100% category coverage) or when `availability = FALSE`, classify as `OUT_OF_STOCK`.
select
    product_id,
    name,
    brand_name,
    category_id,
    primary_category_path,
    origin,
    availability,
    is_top_n_truncated_category,
    crawled_at,
    snapshot_date
from {{ ref('stg_listings') }}
where snapshot_date = (
    select max(snapshot_date)
    from {{ ref('stg_listings') }}
)
qualify row_number() over (
    partition by product_id
    order by crawled_at desc, category_id asc, position asc
) = 1

{% endsnapshot %}
