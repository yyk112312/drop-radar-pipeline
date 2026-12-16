{{ config(materialized='table', schema='marts') }}

-- Restock events: every Sold Out -> In Stock transition, with how long the product actually
-- stayed sold out and how fast it had sold out before that.
-- Grain: one row per restock event (= one version that follows a sold_out version).

with versions as (

    select * from {{ ref('dim_product_scd2') }}

),

sequenced as (

    select
        *,
        lag(availability_status) over (partition by product_key order by valid_from) as previous_status,
        lag(valid_from) over (partition by product_key order by valid_from)          as previous_valid_from,
        lag(version_hours, 2) over (partition by product_key order by valid_from)    as prior_in_stock_hours
    from versions

),

restocks as (

    select *
    from sequenced
    where availability_status = 'in_stock'
      and previous_status = 'sold_out'

)

select
    md5(product_key || '|restock|' || cast(valid_from as varchar)) as restock_event_id,
    product_key,
    product_sk,
    brand,
    sku,
    product_name,
    size,
    version_seq,
    previous_valid_from                                             as sold_out_at,
    valid_from                                                      as restocked_at,
    date_diff('hour', previous_valid_from, valid_from)              as sold_out_duration_hours,
    prior_in_stock_hours                                            as hours_in_stock_before_sellout,
    url
from restocks
