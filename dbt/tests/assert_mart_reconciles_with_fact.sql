-- คืนแถว = ไม่ผ่าน
with m as (
    select sum(n_delivered) as n_delivered, sum(n_late) as n_late
    from {{ ref('mart_on_time_rate') }}
),
f as (
    select count(*) as n_delivered, count_if(is_late) as n_late
    from {{ ref('fact_shipments') }}
    where current_status = 'delivered'
)
select *
from m cross join f
where m.n_delivered <> f.n_delivered
   or m.n_late      <> f.n_late