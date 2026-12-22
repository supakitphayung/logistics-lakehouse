-- 1 แถว = 1 shipment
with events as (
    select * from {{ ref('stg_shipment_events') }}
),

pivoted as (
    select
        shipment_id,
        max(order_id)       as order_id,
        max(seller_id)      as seller_id,
        max(seller_state)   as seller_state,
        max(customer_state) as customer_state,
        max(n_items)        as n_items,
        max(order_value)    as order_value,
        max(promised_ts)    as promised_ts,
        max(case when status = 'created'    then event_ts end) as created_ts,
        max(case when status = 'picked_up'  then event_ts end) as picked_up_ts,
        max(case when status = 'in_transit' then event_ts end) as in_transit_ts,
        max(case when status = 'delivered'  then event_ts end) as delivered_ts,
        max(case when status = 'cancelled'  then event_ts end) as cancelled_ts
    from events
    group by shipment_id
),

flagged as (
    select
        *,
        -- D16: Olist ต้นทางมี picked_up หลัง delivered
        coalesce(picked_up_ts > delivered_ts, false) as is_sequence_anomaly
    from pivoted
)

select
    shipment_id,
    order_id,
    seller_id,
    seller_state,
    customer_state,
    n_items,
    order_value,
    created_ts,
    picked_up_ts,
    in_transit_ts,
    delivered_ts,
    cancelled_ts,
    promised_ts,

    case
        when delivered_ts  is not null then 'delivered'
        when cancelled_ts  is not null then 'cancelled'
        when in_transit_ts is not null then 'in_transit'
        when picked_up_ts  is not null then 'picked_up'
        else 'created'
    end as current_status,

    case when delivered_ts is not null then delivered_ts > promised_ts end as is_late,

    -- ระยะเวลาเป็นชั่วโมง (ทศนิยม) ถ้าลำดับผิดให้ null ไม่เอามาเฉลี่ย
    case when not is_sequence_anomaly
         then date_diff('second', created_ts, picked_up_ts) / 3600.0 end   as hours_to_pickup,
    case when not is_sequence_anomaly
         then date_diff('second', picked_up_ts, delivered_ts) / 3600.0 end as hours_pickup_to_delivered,
    date_diff('second', created_ts, delivered_ts) / 3600.0                 as hours_total,

    is_sequence_anomaly
from flagged