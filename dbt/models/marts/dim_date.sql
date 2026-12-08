{{config(tags=['calendar'], materialized='table')}}
-- 一天一列。新欄位都在這裡從 stg_calendar_day 的 local_date、is_day_off（是否放假，true＝放假）算出來，不存在 calendar_day；note 是官方備註，原樣帶過來
-- 定案（2026-12-07 Andrew「照建議」）：is_workday＝不放假（含補班的週六），跟週末分開判斷；2026-12-08 Andrew「拿掉」is_holiday、holiday_name（這個專案沒有地方用到，上不上班看 is_workday）
select local_date,
       extract(isodow from local_date)::int as weekday,
       extract(isodow from local_date) in (6, 7) as is_weekend,
       not is_day_off as is_workday,
       extract(year from local_date)::int as year,
       extract(month from local_date)::int as month,
       extract(quarter from local_date)::int as quarter,
       raw_id,ingested_at,note,source_version
from {{ref('stg_calendar_day') }}
