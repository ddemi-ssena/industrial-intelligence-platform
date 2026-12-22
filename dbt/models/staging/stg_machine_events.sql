-- One row per machine_events document, renamed and typed. Only failure records exist so far;
-- anomaly events arrive with feature 19.
select
    _id as machine_event_id,
    machine_id,
    event_type,
    "timestamp"::timestamptz as event_at,
    "start"::timestamptz as start_at,
    "end"::timestamptz as end_at,
    failure_type,
    severity,
    source_file,
    source_row::bigint as source_row,
    source_nr,
    source_failure,
    source_severity,
    source_report
from {{ source('raw', 'machine_events') }}
