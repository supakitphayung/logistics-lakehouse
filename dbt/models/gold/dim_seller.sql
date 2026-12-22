-- 1 แถว = 1 seller
with sellers as (
    select
        seller_id,
        max(seller_state) as seller_state,  
        min(event_ts)     as first_seen_ts
    from {{ ref('stg_shipment_events') }}
    group by seller_id
)

select
    s.seller_id,
    s.seller_state,
    st.state_name as seller_state_name,
    st.region     as seller_region,
    s.first_seen_ts
from sellers s
left join {{ ref('br_states') }} st on s.seller_state = st.state