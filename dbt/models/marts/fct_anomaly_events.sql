-- One row per anomaly record the online scorer wrote (machine_events, event_type anomaly).
-- in_failure_window: a documented failure interval of the same machine contains the reading.
with anomalies as (
    select
        machine_event_id as anomaly_id,
        event_id,
        machine_id,
        event_at as anomaly_at,
        (event_at at time zone 'UTC')::date as anomaly_date,
        score,
        model_name,
        model_version
    from {{ ref('stg_machine_events') }}
    where event_type = 'anomaly'
),

windows as (
    select
        anomalies.anomaly_id,
        count(failures.machine_event_id) as failure_count
    from anomalies
    left join {{ ref('stg_machine_events') }} as failures
        on failures.machine_id = anomalies.machine_id
        and failures.event_type = 'failure'
        and anomalies.anomaly_at between failures.start_at and failures.end_at
    group by 1
)

select
    anomalies.anomaly_id,
    anomalies.event_id,
    anomalies.machine_id,
    anomalies.anomaly_at,
    anomalies.anomaly_date,
    anomalies.score,
    anomalies.model_name,
    anomalies.model_version,
    windows.failure_count > 0 as in_failure_window
from anomalies
inner join windows on anomalies.anomaly_id = windows.anomaly_id
