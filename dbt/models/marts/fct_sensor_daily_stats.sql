-- One row per machine, UTC day and sensor: the daily statistics, exported for the API
-- (`/api/analytics/sensor-stats`), which combines days into exact range statistics.
select
    machine_id,
    reading_date,
    sensor,
    sensor_kind,
    reading_count::bigint as reading_count,
    min_value::double as min_value,
    max_value::double as max_value,
    avg_value::double as avg_value,
    stddev_value::double as stddev_value
from {{ ref('int_machine_daily_metrics') }}
