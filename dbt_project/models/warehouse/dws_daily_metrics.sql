-- Daily metrics: DAU, event counts, purchase conversion.
with events as (
    select * from {{ ref('stg_events') }}
),

daily as (
    select
        dt,
        count(distinct user_id)                             as dau,
        count(*)                                            as total_events,
        count(*) filter (where event_type = 'purchase')     as purchases,
        count(distinct session_id)                          as sessions,
        round(
            100.0 * count(*) filter (where event_type = 'purchase')
            / nullif(count(*) filter (where event_type = 'view'), 0), 2
        )                                                   as purchase_rate_pct
    from events
    group by dt
)

select * from daily
