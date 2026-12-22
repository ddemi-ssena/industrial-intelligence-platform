-- One row per (event_id, sensor): the staged readings unpivoted, 15 rows per reading.
-- reading_date is the UTC calendar day, converted explicitly so the session time zone does
-- not matter.
{%- set analog = var('analog_sensors') | map('lower') | list %}
{%- set digital = var('digital_sensors') | map('lower') | list %}

with readings as (
    select
        event_id,
        machine_id,
        reading_at,
        {%- for sensor in analog + digital %}
        {{ sensor }}::double as {{ sensor }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ ref('stg_sensor_readings') }}
),

measurements as (
    select *
    from readings
    unpivot include nulls (value for sensor in ({{ (analog + digital) | join(', ') }}))
)

select
    event_id,
    machine_id,
    reading_at,
    (reading_at at time zone 'UTC')::date as reading_date,
    sensor,
    case
        when sensor in ('{{ analog | join("', '") }}') then 'analog'
        else 'digital'
    end as sensor_kind,
    value
from measurements
