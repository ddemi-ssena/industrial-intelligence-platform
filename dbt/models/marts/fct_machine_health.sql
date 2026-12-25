-- One row per machine and UTC day that has readings: daily operating facts. There are no
-- health levels yet (docs/pipeline.md); features 22-23 define them.
with readings as (
    select
        machine_id,
        reading_at,
        (reading_at at time zone 'UTC')::date as reading_date
    from {{ ref('stg_sensor_readings') }}
),

gaps as (
    select
        *,
        date_diff(
            'millisecond',
            lag(reading_at) over (partition by machine_id, reading_date order by reading_at),
            reading_at
        ) / 1000.0 as gap_seconds
    from readings
),

days as (
    select
        machine_id,
        reading_date,
        count(*) as day_reading_count,
        min(reading_at) as first_reading_at,
        max(reading_at) as last_reading_at,
        max(gap_seconds) as max_gap_seconds
    from gaps
    group by 1, 2
),

metrics as (
    select
        machine_id,
        reading_date,
        max(case when sensor = 'oil_temperature' then avg_value end) as avg_oil_temperature,
        max(case when sensor = 'motor_current' then avg_value end) as avg_motor_current,
        max(case when sensor = 'reservoirs' then avg_value end) as avg_reservoirs,
        max(case when sensor = 'comp' then on_ratio end) as comp_on_ratio
    from {{ ref('int_machine_daily_metrics') }}
    group by 1, 2
),

-- A failure interval overlaps a day when it starts before the next UTC midnight and ends at or
-- after this one. Intervals without both ends are not counted.
failures as (
    select
        days.machine_id,
        days.reading_date,
        count(events.machine_event_id) as failure_overlap_count
    from days
    left join {{ ref('stg_machine_events') }} as events
        on events.machine_id = days.machine_id
        and events.event_type = 'failure'
        and events.start_at < ((days.reading_date + 1)::timestamp at time zone 'UTC')
        and events.end_at >= (days.reading_date::timestamp at time zone 'UTC')
    group by 1, 2
),

anomalies as (
    select machine_id, anomaly_date as reading_date, count(*) as anomaly_count
    from {{ ref('fct_anomaly_events') }}
    group by 1, 2
)

select
    days.machine_id,
    days.reading_date,
    days.day_reading_count::bigint as day_reading_count,
    days.first_reading_at,
    days.last_reading_at,
    days.max_gap_seconds::double as max_gap_seconds,
    failures.failure_overlap_count::bigint as failure_overlap_count,
    failures.failure_overlap_count > 0 as in_failure_window,
    coalesce(anomalies.anomaly_count, 0)::bigint as anomaly_count,
    metrics.avg_oil_temperature,
    metrics.avg_motor_current,
    metrics.avg_reservoirs,
    metrics.comp_on_ratio
from days
inner join failures
    on days.machine_id = failures.machine_id and days.reading_date = failures.reading_date
left join metrics
    on days.machine_id = metrics.machine_id and days.reading_date = metrics.reading_date
left join anomalies
    on days.machine_id = anomalies.machine_id and days.reading_date = anomalies.reading_date
