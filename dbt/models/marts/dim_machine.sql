-- One row per machine seen in the readings; failure_event_count counts its documented failures.
with readings as (
    select
        machine_id,
        min(reading_at) as first_reading_at,
        max(reading_at) as last_reading_at,
        count(*) as reading_count
    from {{ ref('stg_sensor_readings') }}
    group by 1
),

failures as (
    select machine_id, count(*) as failure_event_count
    from {{ ref('stg_machine_events') }}
    where event_type = 'failure'
    group by 1
)

select
    readings.machine_id,
    readings.first_reading_at,
    readings.last_reading_at,
    readings.reading_count::bigint as reading_count,
    coalesce(failures.failure_event_count, 0)::bigint as failure_event_count
from readings
left join failures on readings.machine_id = failures.machine_id
