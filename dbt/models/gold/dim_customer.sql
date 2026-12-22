-- 1 แถว = 1 รัฐของลูกค้า (ข้อมูลไม่มี customer_id จึงทำได้แค่ระดับรัฐ)
with states as (
    select distinct customer_state
    from {{ ref('stg_shipment_events') }}
)

select
    s.customer_state,
    st.state_name as customer_state_name,
    st.region     as customer_region
from states s
left join {{ ref('br_states') }} st on s.customer_state = st.state