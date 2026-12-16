-- Singular test: staging grain must be unique per (product_key, observed_at).
-- dbt's built-in `unique` test only covers a single column, and this grain is composite.

select
    product_key,
    observed_at,
    count(*) as row_count
from {{ ref('stg_drops') }}
group by 1, 2
having count(*) > 1
