-- Singular test: ensure no negative prices and no out-of-bounds discount_depth
-- (excluding explicitly flagged raw price anomalies where original_price <= 0 or price > original_price).
select
    product_id,
    category_id,
    snapshot_date,
    price,
    original_price,
    discount_depth,
    is_price_anomaly_raw
from {{ ref('fct_product_daily') }}
where price < 0
   or original_price < 0
   or (
       not is_price_anomaly_raw
       and (discount_depth < 0 or discount_depth > 1)
   )
