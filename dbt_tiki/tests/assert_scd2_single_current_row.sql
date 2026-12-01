-- Singular test: SCD Type 2 dimensions must have at most one is_current = TRUE row per natural key.
select
    'dim_product' as dimension_name,
    cast(product_id as string) as natural_key,
    count(*) as current_row_count
from {{ ref('dim_product') }}
where is_current = true
group by product_id
having count(*) > 1

union all

select
    'dim_seller' as dimension_name,
    cast(seller_id as string) as natural_key,
    count(*) as current_row_count
from {{ ref('dim_seller') }}
where is_current = true
group by seller_id
having count(*) > 1
