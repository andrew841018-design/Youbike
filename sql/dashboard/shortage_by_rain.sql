-- 圖 3 什麼情況：最近 28 天，台北時間同一個小時，有下雨和沒下雨時借不到車、還不了車的比例（全部的站一起算）
-- 只能說兩件事一起出現，不能說是下雨造成的（下雨的日子不多，剛好是放假日也會有影響）
-- 借不到車＝那個小時至少有一次快照可借車輛是 0；還不了車＝至少有一次可停空位是 0
with latest as (
    select max(slot_hour) as latest_hour
    from production_dbt.mart_station_hourly_youbike_merge
    where observe_time = slot_hour + interval '1 hour'
),
hours as (
    select weather_station_id,
           slot_hour,
           extract(hour from slot_hour at time zone 'Asia/Taipei')::int as taipei_hour,
           min_rent_bikes = 0 as no_bike,
           min_return_bikes = 0 as no_dock
    from production_dbt.mart_station_hourly_youbike_merge
    where slot_hour > (select latest_hour from latest) - interval '28 days'
      and not was_closed
      and observe_time = slot_hour + interval '1 hour'  -- 只用小時結束那一刻的觀測。缺的話這張表會放更早的一筆，拿來減會變成「沒下雨」
),
rain_total as (
    -- 很多 YouBike 站對到同一個氣象站，先變成一個氣象站一個小時一列
    -- 停用的站也留著（雨量是氣象站的）；多拿最前面一個小時，28 天的第一個小時才有得減
    select distinct
           weather_station_id,
           slot_hour,
           extract(hour from slot_hour at time zone 'Asia/Taipei')::int as taipei_hour,
           rainfall_daily_cumulative
    from production_dbt.mart_station_hourly_youbike_merge
    where slot_hour >= (select latest_hour from latest) - interval '28 days'
      and observe_time = slot_hour + interval '1 hour'
),
hourly_rain as (
    -- 官方給的是「今天到現在的總雨量」，減掉前一個小時才是這個小時下的。0 點那個小時剛從 0 開始算，不用減
    -- 前一個小時沒有資料、或雨量故障（NULL）時算不出來，結果是 NULL，下面不採用
    select this_hour.weather_station_id,
           this_hour.slot_hour,
           case
               when this_hour.taipei_hour = 0 then this_hour.rainfall_daily_cumulative
               else this_hour.rainfall_daily_cumulative - hour_before.rainfall_daily_cumulative
           end as rainfall
    from rain_total as this_hour
    left join rain_total as hour_before
        on hour_before.weather_station_id = this_hour.weather_station_id
        and hour_before.slot_hour = this_hour.slot_hour - interval '1 hour'
)
-- 有碰到算 100、沒碰到算 0，平均起來就是百分比。沒下過雨的鐘點是空白
select hours.taipei_hour,
       round(avg(no_bike::int * 100.0) filter (where rainfall > 0), 1) as rain_no_bike_percent,
       round(avg(no_dock::int * 100.0) filter (where rainfall > 0), 1) as rain_no_dock_percent,
       round(avg(no_bike::int * 100.0) filter (where rainfall = 0), 1) as dry_no_bike_percent,
       round(avg(no_dock::int * 100.0) filter (where rainfall = 0), 1) as dry_no_dock_percent
from hours
join hourly_rain
    on hourly_rain.weather_station_id = hours.weather_station_id
    and hourly_rain.slot_hour = hours.slot_hour
where rainfall >= 0  -- 算不出來的（NULL）不採用；負的是雨量計中途歸零，也不採用
group by hours.taipei_hour
order by hours.taipei_hour
