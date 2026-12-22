-- int_sensor_measurements has exactly one row per reading and sensor.
select measurement_rows, reading_rows
from (
    select
        (select count(*) from {{ ref('int_sensor_measurements') }}) as measurement_rows,
        (select count(*) from {{ ref('stg_sensor_readings') }}) as reading_rows
)
where measurement_rows <> reading_rows * {{ var('analog_sensors') | length + var('digital_sensors') | length }}
