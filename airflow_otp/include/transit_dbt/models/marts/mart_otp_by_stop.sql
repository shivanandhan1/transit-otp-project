with stg as (

    select * from {{ ref('stg_otp_results') }}

),

by_stop as (

    select
        route_id,
        stop_id,

        count(*) as total_predictions,
        sum(case when on_time then 1 else 0 end) as on_time_count,
        sum(case when delay_direction = 'LATE' then 1 else 0 end) as late_count,
        sum(case when delay_direction = 'EARLY' then 1 else 0 end) as early_count,

        avg(delay_seconds) as avg_delay_seconds,
        min(delay_seconds) as min_delay_seconds,
        max(delay_seconds) as max_delay_seconds,

        -- on-time performance as a percentage, rounded to 1 decimal.
        -- guarding against divide-by-zero even though it shouldn't
        -- happen given the data, since a mart model should never
        -- crash a downstream dashboard over an edge case like this
        round(
            100.0 * sum(case when on_time then 1 else 0 end)
            / nullif(count(*), 0),
            1
        ) as on_time_pct

    from stg
    group by route_id, stop_id

)

select * from by_stop
order by on_time_pct asc
