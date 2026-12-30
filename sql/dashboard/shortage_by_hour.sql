-- 圖 2 什麼時候：最近 28 天，台北時間每個小時借不到車、還不了車的比例（全部的站一起算），上班日和放假日分開看
-- 借不到車＝那個小時至少有一次快照可借車輛是 0；還不了車＝至少有一次可停空位是 0
with latest as (
    select max(slot_hour) as latest_hour
    from production_dbt.mart_station_hourly
),
hours as (
    select slot_hour at time zone 'Asia/Taipei' as taipei_time,
           min_rent_bikes = 0 as no_bike,
           min_return_bikes = 0 as no_dock
    from production_dbt.mart_station_hourly
    where slot_hour > (select latest_hour from latest) - interval '28 days'
      and not was_closed
)
-- 有碰到算 100、沒碰到算 0，平均起來就是百分比。資料還沒有放假日（或上班日）時是空白
select extract(hour from hours.taipei_time)::int as taipei_hour,
       round(avg(no_bike::int * 100.0) filter (where is_workday), 1) as workday_no_bike_percent,
       round(avg(no_dock::int * 100.0) filter (where is_workday), 1) as workday_no_dock_percent,
       round(avg(no_bike::int * 100.0) filter (where not is_workday), 1) as day_off_no_bike_percent,
       round(avg(no_dock::int * 100.0) filter (where not is_workday), 1) as day_off_no_dock_percent
from hours
join production_dbt.dim_date on dim_date.local_date = hours.taipei_time::date
group by taipei_hour
order by taipei_hour
