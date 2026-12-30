-- 每個來源最近一次成功、最近一次失敗：排查時先看這個，再決定要不要重播
with last_success as (
    select distinct on (source) source, slot_time, finished_at, inserted_count, skipped_count, rejected_count
    from run_status
    where status = 'succeeded'
    order by source, finished_at desc
),
latest_failure as (
    select distinct on (source) source, slot_time, finished_at, error_code
    from run_status
    where status = 'failed'
    order by source, finished_at desc
)
select
    source,
    last_success.slot_time as success_slot,
    last_success.finished_at as success_at,
    last_success.inserted_count,
    last_success.skipped_count,
    last_success.rejected_count,
    latest_failure.slot_time as failure_slot,
    latest_failure.finished_at as failure_at,
    latest_failure.error_code
from last_success
full join latest_failure using (source)
order by source;
