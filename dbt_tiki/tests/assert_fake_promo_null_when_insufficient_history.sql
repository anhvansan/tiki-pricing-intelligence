-- Singular test (Metric Catalog 2.2): is_fake_promo must remain NULL
-- whenever history_days_count < 14 (insufficient 30d history).
select
    product_id,
    category_id,
    snapshot_date,
    history_days_count,
    has_sufficient_history,
    is_fake_promo
from {{ ref('mart_promo_quality') }}
where (history_days_count < 14 or not has_sufficient_history)
  and is_fake_promo is not null
