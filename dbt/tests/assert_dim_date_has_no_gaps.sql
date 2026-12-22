-- dim_date has one row per day from its first to its last day (0 rows when empty).
select day_rows, span_days
from (
    select
        count(*) as day_rows,
        coalesce(date_diff('day', min(date_day), max(date_day)) + 1, 0) as span_days
    from {{ ref('dim_date') }}
)
where day_rows <> span_days
