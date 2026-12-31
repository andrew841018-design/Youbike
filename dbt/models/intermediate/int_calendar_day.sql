{{config(tags=['calendar'])}}
-- 一天一列。is_workday 從 stg_calendar_day 的 is_day_off（是否放假，true＝放假）算出來，不存在 calendar_day
-- 定案（2026-12-07 Andrew「照建議」）：is_workday＝不放假（含補班的週六），跟週末分開判斷；2026-12-08 Andrew「拿掉」is_holiday、holiday_name
-- note 是官方備註（例：國慶日、補假），原樣帶給 dim_date；星期、週末、年月季在 dim_date 從 local_date 算
-- 2026-12-31 晚 重新掃描：分析用的 note 與 dim_date 的星期、週末、年月季恢復；追查欄（raw_id、ingested_at、source_version）只留在 stg_calendar_day
select local_date,
       not is_day_off as is_workday,
       note
from {{ref('stg_calendar_day') }}
