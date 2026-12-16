{{ config(materialized='ephemeral') }}

-- Change detection for SCD Type 2: collapse the observation stream into versions.
-- A new version starts whenever availability OR the official price changes. Everything in
-- between is the same state, so keeping it would only inflate history.

with observations as (

    select * from {{ ref('stg_drops') }}

),

ordered as (

    select
        *,
        row_number() over (partition by product_key order by observed_at)          as observation_seq,
        lag(availability_status) over (partition by product_key order by observed_at) as previous_status,
        lag(price_original) over (partition by product_key order by observed_at)   as previous_price_original
    from observations

),

changes as (

    select *
    from ordered
    where previous_status is null
       or availability_status is distinct from previous_status
       or price_original is distinct from previous_price_original

),

versioned as (

    select
        product_key,
        brand,
        sku,
        product_name,
        colorway,
        size,
        category,
        availability_status,
        price_original,
        price_krw,
        fx_rate,
        currency,
        observed_at as valid_from,
        lead(observed_at) over (partition by product_key order by observed_at) as next_change_at,
        row_number() over (partition by product_key order by observed_at)      as version_seq,
        source_name,
        url
    from changes

)

select * from versioned
