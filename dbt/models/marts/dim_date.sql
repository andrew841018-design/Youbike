{{config(tags=['calendar'], materialized='table')}}
-- 一天一列。欄位怎麼算在 int_calendar_day；這裡存成表給 mart 和 Metabase 用
select local_date, weekday, is_weekend, is_workday, year, month, quarter,
       raw_id, ingested_at, note, source_version
from {{ref('int_calendar_day') }}
