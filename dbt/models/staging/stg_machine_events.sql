-- One row per machine_events document, renamed and typed: failure intervals and the scorer's
-- anomalies. The columns of the other type are null.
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
    source_report,
    event_id,
    score::double as score,
    model_name,
    model_version
from {{ source('raw', 'machine_events') }}
