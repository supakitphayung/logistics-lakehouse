-- 1 แถว = 1 event (silver ผ่าน dedupe มาแล้ว)
select
    event_id,
    shipment_id,
    order_id,
    status,
    event_ts,
    seller_id,
    seller_state,
    customer_state,
    n_items,
    order_value,
    promised_ts,
    courier_id,
    arrival_dt,
    ingested_at
from {{ source('silver', 'shipment_events') }}