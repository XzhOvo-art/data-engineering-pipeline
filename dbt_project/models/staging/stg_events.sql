-- Staging: one row per event, already deduplicated by the Spark job.
select
    event_id,
    user_id,
    session_id,
    event_type,
    page,
    device,
    ts,
    dt
from public.stg_events
where event_id is not null
