with source as (

    select * from {{ source('transit_raw', 'otp_results') }}

),

cleaned as (

    select
        route_id,
        realtime_trip_id,
        static_trip_id,
        stop_id,
        scheduled_epoch,
        predicted_epoch,
        delay_seconds,
        on_time,
        loaded_at,

        -- derived fields, computed once here so every downstream model
        -- gets the same consistent definitions instead of recalculating
        to_timestamp_ntz(scheduled_epoch) as scheduled_at_utc,
        to_timestamp_ntz(predicted_epoch) as predicted_at_utc,

        case
            when delay_seconds < 0 then 'EARLY'
            when delay_seconds = 0 then 'EXACT'
            else 'LATE'
        end as delay_direction

    from source

    -- basic data-quality filter: a row with no trip or stop ID is not
    -- usable downstream, and shouldn't silently pass through
    where realtime_trip_id is not null
      and stop_id is not null

)

select * from cleaned
