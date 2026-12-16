{{ config(materialized='view', schema='staging') }}

-- Resale feed → typed rows, KRW first. Resale prices are the "what it actually sells for"
-- side of the premium calculation; they are never treated as availability for the drop.

with source as (

    select * from {{ source('raw', 'bronze_observations') }}
    where source = 'resale'

),

normalised as (

    select
        upper(trim(sku))                     as resale_sku,
        trim(brand)                          as brand,
        trim(product_name)                   as product_name,
        nullif(trim(colorway), '')           as colorway,
        nullif(trim(size), '')               as size,
        lower(trim(category))                as category,
        case
            when lower(trim(status)) in ('in_stock', 'instock', 'in stock', 'available') then 'in_stock'
            when lower(trim(status)) in ('sold_out', 'soldout', 'sold out', 'out_of_stock') then 'sold_out'
            else 'unknown'
        end                                  as listing_status,
        try_cast(price as decimal(18, 2))    as price_original,
        upper(trim(currency))                as currency,
        cast(observed_at as timestamptz)     as observed_at,
        dt,
        hr,
        source_name,
        url,
        cast(ingested_at as timestamptz)     as ingested_at
    from source
    where sku is not null

),

fx as (

    select
        cast(month as varchar)          as month,
        cast(usd_krw as decimal(18, 2)) as usd_krw
    from {{ ref('fx_rates') }}

)

select
    n.resale_sku,
    n.brand,
    n.product_name,
    n.colorway,
    n.size,
    n.category,
    n.listing_status,
    n.price_original,
    n.currency,
    coalesce(fx.usd_krw, {{ var('fx_default_usd_krw') }}) as fx_rate,
    case
        when n.currency = 'KRW' then n.price_original
        else round(n.price_original * coalesce(fx.usd_krw, {{ var('fx_default_usd_krw') }}), 0)
    end as price_krw,
    n.observed_at,
    n.dt,
    n.hr,
    n.source_name,
    n.url,
    n.ingested_at
from normalised n
left join fx
    on strftime(n.observed_at at time zone 'UTC', '%Y-%m') = fx.month
qualify row_number() over (partition by n.resale_sku, n.observed_at order by n.ingested_at desc) = 1
