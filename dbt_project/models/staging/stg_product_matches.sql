{{ config(materialized='view', schema='staging') }}

-- Silver matching output, newest match per official SKU.
-- A product can be re-matched when a marketplace renames a listing; only the latest mapping
-- is kept so the premium mart never double-counts a size.

with matches as (

    select
        match_id,
        product_key,
        upper(trim(official_sku)) as official_sku,
        official_brand,
        official_name,
        official_size,
        upper(trim(resale_sku))   as resale_sku,
        resale_brand,
        resale_name,
        resale_size,
        match_method,
        cast(match_score as double) as match_score,
        cast(matched_at as timestamptz) as matched_at
    from {{ source('raw', 'product_match') }}

)

select *
from matches
qualify row_number() over (partition by official_sku order by matched_at desc) = 1
