-- Singular test: exactly one open (is_current) version per product.
-- Zero means the product disappeared; two means the close-out pass failed.

select
    product_key,
    count(*) filter (where is_current) as current_rows,
    count(*)                           as total_versions
from {{ ref('dim_product_scd2') }}
group by 1
having count(*) filter (where is_current) <> 1
