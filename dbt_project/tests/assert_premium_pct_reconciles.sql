-- Singular test: the premium percentage in the mart must equal the premium in won.
-- Guards against someone editing one expression and forgetting the other.

select
    product_key,
    resale_price_krw,
    landed_cost_krw,
    resale_premium_pct,
    round(100.0 * (resale_price_krw - landed_cost_krw) / nullif(landed_cost_krw, 0), 1) as expected_pct
from {{ ref('mart_drop_premium') }}
where resale_price_krw is not null
  and abs(
        resale_premium_pct
        - round(100.0 * (resale_price_krw - landed_cost_krw) / nullif(landed_cost_krw, 0), 1)
      ) > 0.11
