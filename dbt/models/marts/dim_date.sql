-- One row per UTC calendar day from the first to the last reading day, with no gaps. Empty
-- readings give an empty table.
with bounds as (
    select
        min((reading_at at time zone 'UTC')::date) as first_day,
        max((reading_at at time zone 'UTC')::date) as last_day
    from {{ ref('stg_sensor_readings') }}
),

days as (
    select unnest(generate_series(first_day, last_day, interval 1 day))::date as date_day
    from bounds
    where first_day is not null
)

select
    date_day,
    year(date_day)::integer as year,
    month(date_day)::integer as month,
    day(date_day)::integer as day,
    isodow(date_day)::integer as iso_day_of_week,
    isodow(date_day) >= 6 as is_weekend
from days
