-- 1 แถว = 1 วัน ครอบคลุมตั้งแต่ event แรกจนถึงวันสัญญาส่งที่ไกลที่สุด
with bounds as (
    select
        cast(min(event_ts) as date) as d0,
        cast(greatest(max(event_ts), max(promised_ts)) as date) as d1
    from {{ ref('stg_shipment_events') }}
)

select
    d                               as date_day,
    year(d)                         as year,
    month(d)                        as month,
    day(d)                          as day_of_month,
    day_of_week(d)                  as day_of_week,     -- 1 = จันทร์ ... 7 = อาทิตย์
    date_format(d, '%W')            as day_name,
    day_of_week(d) in (6, 7)        as is_weekend
from bounds
cross join unnest(sequence(d0, d1, interval '1' day)) as t(d)