-- Singular test (R13 reconciliation): distinct product_id count per (category_id, snapshot_date)
-- in fct_product_daily must match stg_listings 100% (no dropped or duplicated SKUs).
with fct_counts as (
    select
        category_id,
        snapshot_date,
        count(distinct product_id) as fct_cnt
    from {{ ref('fct_product_daily') }}
    group by category_id, snapshot_date
),

stg_counts as (
    select
        category_id,
        snapshot_date,
        count(distinct product_id) as stg_cnt
    from {{ ref('stg_listings') }}
    group by category_id, snapshot_date
)

select
    coalesce(f.category_id, s.category_id) as category_id,
    coalesce(f.snapshot_date, s.snapshot_date) as snapshot_date,
    f.fct_cnt,
    s.stg_cnt
from fct_counts as f
full outer join stg_counts as s
    on f.category_id = s.category_id
    and f.snapshot_date = s.snapshot_date
where coalesce(f.fct_cnt, -1) != coalesce(s.stg_cnt, -1)
