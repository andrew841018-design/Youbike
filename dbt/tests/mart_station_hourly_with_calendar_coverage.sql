{{config(tags=['calendar'])}}
-- 三來源對帳（D31，延伸 E15）：回傳的每一列都是一個問題，0 列才算通過；severity 用預設的 error，失敗時日曆 DAG 紅燈
-- 問題一：B 有資料的台北日期，日曆查不到（dim_date 的 is_workday 不會是 NULL，NULL 只代表沒接到）
with missing_calendar as (
    select distinct local_date, 'no calendar for this local_date'::text as reason
    from {{ref('mart_station_hourly_with_calendar')}}
    where is_workday is null
)
select * from missing_calendar
