-- One row per logical reading: the canonical copy of each event_id (ADR-0002) is the one with
-- the lowest token, then the lowest _id. ObjectId hex strings have a fixed length, so text order
-- is ObjectId order. copy_id is the kept copy's _id; copy_count is how many physical copies were
-- seen (normally 1).
with copies as (
    select
        *,
        row_number() over (partition by event_id order by token, _id) as copy_rank,
        count(*) over (partition by event_id) as copy_count
    from {{ source('raw', 'sensor_readings') }}
)

select
    event_id,
    machine_id,
    source,
    "timestamp"::timestamptz as reading_at,
    token::bigint as token,
    processing_version,
    _id as copy_id,
    copy_count::integer as copy_count,
    {%- for sensor in var('analog_sensors') %}
    "{{ sensor }}"::double as {{ sensor | lower }},
    {%- endfor %}
    {%- for sensor in var('digital_sensors') %}
    "{{ sensor }}"::tinyint as {{ sensor | lower }}{{ "," if not loop.last }}
    {%- endfor %}
from copies
where copy_rank = 1
