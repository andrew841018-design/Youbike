{{config(tags=['calendar'])}}
-- 一天一列。is_workday 從 stg_calendar_day 的 is_day_off（是否放假，true＝放假）算出來，不存在 calendar_day
-- 定案（2026-12-07 Andrew「照建議」）：is_workday＝不放假（含補班的週六），跟週末分開判斷；2026-12-08 Andrew「拿掉」is_holiday、holiday_name
-- 2026-12-31 Andrew「把『非必要的』設計都拿掉」：拿掉 weekday、is_weekend、year、month、quarter、raw_id、ingested_at、note、source_version（儀表板只用 local_date、is_workday）
select local_date,
       not is_day_off as is_workday
from {{ref('stg_calendar_day') }}
