-- One row per (machine_id, UTC day, sensor). on_ratio is the share of readings at 1, for
-- digital sensors only; stddev_value is null when the day has a single reading.
with measurements as (
    select * from {{ ref('int_sensor_measurements') }}
),

days as (
    select
        machine_id,
        (reading_at at time zone 'UTC')::date as reading_date,
        count(*) as day_reading_count,
        min(reading_at) as first_reading_at,
        max(reading_at) as last_reading_at
    from {{ ref('stg_sensor_readings') }}
    group by 1, 2
),

sensor_days as (
    select
        machine_id,
        reading_date,
        sensor,
        sensor_kind,
        count(*) as reading_count,
        min(value) as min_value,
        max(value) as max_value,
        avg(value) as avg_value,
        case when count(*) > 1 then stddev_samp(value) end as stddev_value
    from measurements
    group by 1, 2, 3, 4
)

select
    sensor_days.machine_id,
    sensor_days.reading_date,
    sensor_days.sensor,
    sensor_days.sensor_kind,
    sensor_days.reading_count,
    sensor_days.min_value,
    sensor_days.max_value,
    sensor_days.avg_value,
    sensor_days.stddev_value,
    case when sensor_days.sensor_kind = 'digital' then sensor_days.avg_value end as on_ratio,
    days.day_reading_count,
    days.first_reading_at,
    days.last_reading_at
from sensor_days
inner join days
    on sensor_days.machine_id = days.machine_id
    and sensor_days.reading_date = days.reading_date
