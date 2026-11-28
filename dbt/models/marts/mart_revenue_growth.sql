-- Exercise 3: month-over-month revenue growth (LAG)
with monthly as (
    select
        d.ym,
        sum(f.total_amount) as revenue
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }}   d on f.date_key = d.date_key
    group by d.ym
),

with_prev as (
    select
        ym,
        revenue,
        lag(revenue) over (order by ym) as prev_revenue
    from monthly
)

select
    ym,
    revenue,
    prev_revenue,
    revenue - prev_revenue                                  as revenue_change,
    round((revenue - prev_revenue) / prev_revenue * 100, 2) as growth_pct
from with_prev
order by ym
