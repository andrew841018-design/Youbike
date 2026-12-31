第一{{config(tags=['calendar'])}}
select local_date, is_day_off
from {{source('calendar','calendar_day')}}
