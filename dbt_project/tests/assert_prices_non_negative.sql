-- Singular test: no official or resale price may be zero or negative, and the landed cost of a
-- matched product must stay positive. A zero price is the single most common parse regression,
-- and it silently destroys every premium percentage downstream.
-- Returns failing rows; an empty result means the test passes.

select
    'dim_product_scd2' as model,
    product_key        as key,
    official_price_krw as price,
    'official price <= 0' as reason
from {{ ref('dim_product_scd2') }}
where official_price_krw is null
   or official_price_krw <= 0

union all

select
    'stg_resale',
    resale_sku,
    price_krw,
    'resale price <= 0'
from {{ ref('stg_resale') }}
where price_krw is null
   or price_krw <= 0

union all

select
    'mart_drop_premium',
    product_key,
    landed_cost_krw,
    'landed cost <= 0'
from {{ ref('mart_drop_premium') }}
where landed_cost_krw is null
   or landed_cost_krw <= 0
