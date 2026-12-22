-- One fact row per distinct event_id in the raw layer, whatever the number of physical copies.
select mart_rows, raw_event_ids
from (
    select
        (select count(*) from {{ ref('fct_sensor_readings') }}) as mart_rows,
        (select count(distinct event_id) from {{ source('raw', 'sensor_readings') }}) as raw_event_ids
)
where mart_rows <> raw_event_ids
