-- Singular test: SCD Type 2 ranges must be coherent.
--   1. valid_from < valid_to
--   2. no two versions of the same product may overlap
-- Either failure means history is corrupted (the classic "the same row was valid twice" bug that
-- double-counts in every downstream aggregate).

with invalid_range as (

    select
        product_key,
        product_sk,
        valid_from,
        valid_to,
        'valid_from >= valid_to' as reason
    from {{ ref('dim_product_scd2') }}
    where valid_from >= valid_to

),

overlapping as (

    select
        a.product_key,
        a.product_sk,
        a.valid_from,
        a.valid_to,
        'overlaps ' || b.product_sk as reason
    from {{ ref('dim_product_scd2') }} a
    join {{ ref('dim_product_scd2') }} b
        on a.product_key = b.product_key
       and a.product_sk <> b.product_sk
       and a.valid_from < b.valid_to
       and b.valid_from < a.valid_to

)

select * from invalid_range
union all
select * from overlapping
