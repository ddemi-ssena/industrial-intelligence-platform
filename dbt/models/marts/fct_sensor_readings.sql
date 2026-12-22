-- One row per logical reading (the canonical copy kept by staging), with its UTC day.
select
    event_id,
    machine_id,
    reading_at,
    (reading_at at time zone 'UTC')::date as reading_date,
    processing_version,
    {%- for sensor in var('analog_sensors') + var('digital_sensors') %}
    {{ sensor | lower }}{{ "," if not loop.last }}
    {%- endfor %}
from {{ ref('stg_sensor_readings') }}
