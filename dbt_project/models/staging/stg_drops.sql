{{ config(materialized='view', schema='staging') }}

-- Official drop feed → one typed row per product-size observation.
-- Nothing is filtered here except rows that have no SKU at all: without a SKU a row cannot be
-- versioned or matched, and the quality gate already blocks such a partition upstream.

with source as (

    select * from {{ source('raw', 'bronze_observations') }}
    where source = 'official'

),

normalised as (

    select
        {{ product_key('brand', 'sku') }} as product_key,
        trim(brand)                          as brand,
        upper(trim(sku))                     as sku,
        trim(product_name)                   as product_name,
        nullif(trim(colorway), '')           as colorway,
        nullif(trim(size), '')               as size,
        lower(trim(category))                as category,
        case
            when lower(trim(status)) in ('in_stock', 'instock', 'in stock', 'available') then 'in_stock'
            when lower(trim(status)) in ('sold_out', 'soldout', 'sold out', 'out_of_stock') then 'sold_out'
            else 'unknown'
        end                                  as availability_status,
        try_cast(price as decimal(18, 2))    as price_original,
        upper(trim(currency))                as currency,
        cast(observed_at as timestamptz)     as observed_at,
        dt,
        hr,
        source_name,
        url,
        batch_id,
        cast(ingested_at as timestamptz)     as ingested_at
    from source
    where sku is not null

),

fx as (

    select
        cast(month as varchar)        as month,
        cast(usd_krw as decimal(18, 2)) as usd_krw
    from {{ ref('fx_rates') }}

)

select
    n.product_key,
    n.brand,
    n.sku,
    n.product_name,
    n.colorway,
    n.size,
    n.category,
    n.availability_status,
    n.price_original,
    n.currency,
    coalesce(fx.usd_krw, {{ var('fx_default_usd_krw') }}) as fx_rate,
    case
        when n.currency = 'USD'
            then round(n.price_original * coalesce(fx.usd_krw, {{ var('fx_default_usd_krw') }}), 0)
        else n.price_original
    end as price_krw,
    n.observed_at,
    n.dt,
    n.hr,
    n.source_name,
    n.url,
    n.batch_id,
    n.ingested_at
from normalised n
left join fx
    on strftime(n.observed_at at time zone 'UTC', '%Y-%m') = fx.month
-- A retried collector can re-land the same snapshot; keep the newest load per grain.
qualify row_number() over (partition by n.product_key, n.observed_at order by n.ingested_at desc) = 1
