{{config(tags=['calendar'])}}
select calendar_day.raw_id,calendar_day.local_date,calendar_day.is_day_off,calendar_day.ingested_at,calendar_day.note
        ,calendar.sha_256::text as source_version
from {{source('calendar','calendar_day')}} as calendar_day
join {{source('calendar','calendar')}} as calendar on calendar_day.raw_id = calendar.id