-- 1 แถว = seller 1 ราย × รัฐลูกค้า 1 รัฐ (เฉพาะ shipment ที่ส่งถึงแล้ว)
with delivered as (
    select *
    from {{ ref('fact_shipments') }}
    where current_status = 'delivered'
)

select
    d.seller_id,
    s.seller_state,
    s.seller_region,
    d.customer_state,
    c.customer_region,

    count(*)                                   as n_delivered,
    count_if(d.is_late)                        as n_late,
    1 - count_if(d.is_late) * 1.0 / count(*)   as on_time_rate,

    avg(d.hours_total)                         as avg_hours_total,
    avg(d.hours_pickup_to_delivered)           as avg_hours_pickup_to_delivered,
    count_if(d.is_sequence_anomaly)            as n_sequence_anomaly
from delivered d
left join {{ ref('dim_seller') }}   s on d.seller_id = s.seller_id
left join {{ ref('dim_customer') }} c on d.customer_state = c.customer_state
group by 1, 2, 3, 4, 5