{{config(tags=['calendar'], materialized='table')}}
-- 一天一列。is_workday 怎麼算在 int_calendar_day；這裡存成表給 shortage_by_hour 用
select local_date, is_workday
from {{ref('int_calendar_day') }}
