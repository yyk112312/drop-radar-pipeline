{{ config(materialized='table', schema='marts') }}

-- Gold mart: official drop vs resale, in money you can compare.
--
-- The only honest way to compare a $180 drop with a ₩329,000 resale listing is the landed cost:
--
--     landed = price_krw x (1 + duty) x (1 + VAT) + shipping
--
-- with duty waived under the $150 duty-free threshold, and the duty/VAT/shipping assumptions kept
-- in seeds/tariff_rates.csv so they are reviewable instead of buried in SQL.
--
-- Grain: one row per product (current version of the SCD2 dimension).

with dim as (

    select * from {{ ref('dim_product_scd2') }}

),

current_version as (

    select * from dim where is_current

),

first_seen as (

    select product_key, min(valid_from) as first_seen_at
    from dim
    group by 1

),

sellout as (

    select
        product_key,
        min(valid_from) as first_sold_out_at,
        count(*)        as sellout_count
    from dim
    where availability_status = 'sold_out'
    group by 1

),

restocks as (

    select
        product_key,
        count(*)                            as restock_count,
        avg(sold_out_duration_hours)        as avg_sold_out_duration_hours,
        min(restocked_at)                   as first_restocked_at
    from {{ ref('fct_restock_events') }}
    group by 1

),

matches as (

    select * from {{ ref('stg_product_matches') }}

),

latest_resale as (

    select
        resale_sku,
        price_krw     as resale_price_krw,
        observed_at   as resale_observed_at,
        url           as resale_url
    from (
        select
            *,
            row_number() over (partition by resale_sku order by observed_at desc) as rn
        from {{ ref('stg_resale') }}
    ) ranked
    where rn = 1

),

tariff as (

    select * from {{ ref('tariff_rates') }}

),

tariff_default as (

    select * from tariff where category = 'default'

),

joined as (

    select
        c.product_key,
        c.brand,
        c.sku,
        c.product_name,
        c.size,
        c.category,
        c.availability_status,
        c.official_price_usd,
        c.official_price_krw,
        c.currency,
        c.fx_rate,
        m.match_method,
        m.match_score,
        r.resale_price_krw,
        r.resale_observed_at,
        r.resale_url,
        f.first_seen_at,
        s.first_sold_out_at,
        s.sellout_count,
        coalesce(rs.restock_count, 0)        as restock_count,
        rs.avg_sold_out_duration_hours,
        rs.first_restocked_at,
        coalesce(t.duty_rate, d.duty_rate)                        as duty_rate,
        coalesce(t.vat_rate, d.vat_rate)                          as vat_rate,
        coalesce(t.shipping_krw, d.shipping_krw)                  as shipping_krw,
        coalesce(t.duty_free_threshold_usd, d.duty_free_threshold_usd) as duty_free_threshold_usd
    from current_version c
    left join matches m
        on m.product_key = c.product_key
    left join latest_resale r
        on r.resale_sku = m.resale_sku
    left join first_seen f
        on f.product_key = c.product_key
    left join sellout s
        on s.product_key = c.product_key
    left join restocks rs
        on rs.product_key = c.product_key
    left join tariff t
        on t.category = c.category
    cross join tariff_default d

),

landed as (

    select
        *,
        case
            when currency = 'KRW' then 0.0
            when official_price_usd is not null and official_price_usd <= duty_free_threshold_usd then 0.0
            else duty_rate
        end as applied_duty_rate,
        round(
            case
                when currency = 'KRW' then official_price_krw
                else official_price_krw
                     * (1 + case
                                when official_price_usd is not null
                                 and official_price_usd <= duty_free_threshold_usd then 0.0
                                else duty_rate
                            end)
                     * (1 + vat_rate)
            end
            + shipping_krw,
            0
        ) as landed_cost_krw
    from joined

),

final as (

    select
        product_key,
        brand,
        sku,
        product_name,
        size,
        category,
        availability_status,
        official_price_usd,
        official_price_krw,
        fx_rate,
        applied_duty_rate,
        vat_rate,
        shipping_krw,
        landed_cost_krw,
        match_method,
        match_score,
        resale_price_krw,
        resale_observed_at,
        resale_url,
        resale_price_krw - landed_cost_krw                                   as resale_premium_krw,
        round(100.0 * (resale_price_krw - landed_cost_krw)
              / nullif(landed_cost_krw, 0), 1)                               as resale_premium_pct,
        case
            when resale_price_krw is null then 'no_resale'
            when resale_price_krw < landed_cost_krw then 'below_landed'
            when resale_price_krw < landed_cost_krw * 1.25 then '0-25%'
            when resale_price_krw < landed_cost_krw * 1.50 then '25-50%'
            else '50%+'
        end                                                                  as premium_band,
        first_seen_at,
        first_sold_out_at,
        round(date_diff('minute', first_seen_at, first_sold_out_at) / 60.0, 1) as hours_to_first_sellout,
        sellout_count,
        restock_count,
        round(avg_sold_out_duration_hours, 1)                                as avg_sold_out_duration_hours,
        first_restocked_at,
        cast(first_seen_at as date)                                          as drop_date
    from landed

)

select * from final
