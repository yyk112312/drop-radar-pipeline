{{ config(materialized='table', schema='marts') }}

-- SCD Type 2 product dimension.
--
-- Grain: one row per (product_key, version). A version closes when availability or the official
-- price changes, which is what preserves the thing this project exists to measure — the
-- In Stock ↔ Sold Out lifecycle and the price the drop actually charged at each point.
--
-- Why a table and not an incremental model: at hobby scale a full rebuild of the dimension
-- costs milliseconds and can never drift. The production upgrade path (documented in
-- README.md → "SCD Type 2 at real volume") is `incremental` with `unique_key='product_sk'`,
-- a close-out pass (`update ... set valid_to = :run_ts where is_current and product_key in
-- (changed)`) and `delete+insert` on the affected keys.

with versions as (

    select * from {{ ref('int_official_availability') }}

),

final as (

    select
        md5(product_key || '|' || cast(valid_from as varchar)) as product_sk,
        product_key,
        version_seq,
        brand,
        sku,
        product_name,
        colorway,
        size,
        category,
        availability_status,
        case when currency = 'USD' then price_original end as official_price_usd,
        price_krw                                         as official_price_krw,
        fx_rate,
        currency,
        valid_from,
        coalesce(next_change_at, cast('9999-12-31 00:00:00+00' as timestamptz)) as valid_to,
        next_change_at is null                            as is_current,
        case
            when next_change_at is null then null
            else date_diff('hour', valid_from, next_change_at)
        end                                               as version_hours,
        source_name,
        url
    from versions

)

select * from final
