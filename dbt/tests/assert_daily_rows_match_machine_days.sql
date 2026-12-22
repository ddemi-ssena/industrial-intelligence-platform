-- Daily metrics have one row per machine-day and sensor; fct_machine_health one per machine-day.
with machine_days as (
    select count(*) as machine_days
    from (
        select distinct machine_id, (reading_at at time zone 'UTC')::date
        from {{ ref('stg_sensor_readings') }}
    )
)

select machine_days, metric_rows, health_rows
from (
    select
        (select machine_days from machine_days) as machine_days,
        (select count(*) from {{ ref('int_machine_daily_metrics') }}) as metric_rows,
        (select count(*) from {{ ref('fct_machine_health') }}) as health_rows
)
where metric_rows <> machine_days * {{ var('analog_sensors') | length + var('digital_sensors') | length }} or health_rows <> machine_days
