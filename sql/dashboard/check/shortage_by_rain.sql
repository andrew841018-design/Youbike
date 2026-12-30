-- 圖 3 的對帳：車從來源表 response、雨從來源表 weather_observation 重算；哪一站用哪個氣象站沿用 int_station_weather_mapping
-- 不是圖錯、也會不一樣的兩種情況，都很少見：
-- 1. 氣象署多了一個更近的氣象站：圖裡舊的小時還是用原本那站，這裡會改用新的站，最多 28 天後就一樣
-- 2. 某個氣象站只有一兩站在用，而那一兩站前一個小時剛好都沒有資料：圖算不出那個小時的雨量，這裡算得出來
with bike_hours as (
    select distinct date_trunc('hour', slot_time) as slot_hour
    from response
),
latest as (
    -- 車和天氣都有的最後一個小時。天氣要的是那個小時結束時的觀測，所以加 1 小時
    select max(bike_hours.slot_hour) as latest_hour
    from bike_hours
    join weather_observation on weather_observation.observe_time = bike_hours.slot_hour + interval '1 hour'
),
hours as (
    select station_id,
           date_trunc('hour', slot_time) as slot_hour,
           min(available_rent_bikes) = 0 as no_bike,
           min(available_return_bikes) = 0 as no_dock
    from response
    where slot_time >= (select latest_hour from latest) - interval '671 hours'  -- 28 天＝672 個小時，含最新這個
      and slot_time < (select latest_hour from latest) + interval '1 hour'
    group by station_id, date_trunc('hour', slot_time)
    having bool_and(station_active = '1')
),
hourly_rain as (
    -- 小時結束時的「今天到現在總雨量」減掉小時開始時的。0 點那個小時不用減（0 點那筆是昨天一整天的總雨量）
    -- 圖只看得到有抓到車的小時：前一個小時完全沒抓到車，圖就算不出雨量，所以這裡也要求前一個小時有車的資料
    select hour_end.station_id as weather_station_id,
           hour_end.observe_time - interval '1 hour' as slot_hour,
           case
               when extract(hour from (hour_end.observe_time - interval '1 hour') at time zone 'Asia/Taipei') = 0 then hour_end.rainfall_daily_cumulative
               else hour_end.rainfall_daily_cumulative - hour_start.rainfall_daily_cumulative
           end as rainfall
    from weather_observation as hour_end
    left join weather_observation as hour_start
        on hour_start.station_id = hour_end.station_id
        and hour_start.observe_time = hour_end.observe_time - interval '1 hour'
        and hour_start.observe_time - interval '1 hour' in (select slot_hour from bike_hours)
        -- dbt 的天氣表從第一筆觀測的那個小時開始，更早的小時圖上沒有，所以第一筆不能拿來減，也不能當結束
        and hour_start.observe_time > (select min(observe_time) from weather_observation)
    where hour_end.observe_time > (select min(observe_time) from weather_observation)
)
select extract(hour from hours.slot_hour at time zone 'Asia/Taipei')::int as taipei_hour,
       round(100.0 * count(*) filter (where no_bike and rainfall > 0) / nullif(count(*) filter (where rainfall > 0), 0), 1) as rain_no_bike_percent,
       round(100.0 * count(*) filter (where no_dock and rainfall > 0) / nullif(count(*) filter (where rainfall > 0), 0), 1) as rain_no_dock_percent,
       round(100.0 * count(*) filter (where no_bike and rainfall = 0) / nullif(count(*) filter (where rainfall = 0), 0), 1) as dry_no_bike_percent,
       round(100.0 * count(*) filter (where no_dock and rainfall = 0) / nullif(count(*) filter (where rainfall = 0), 0), 1) as dry_no_dock_percent
from hours
join production_dbt.int_station_weather_mapping as mapping
    on mapping.station_id = hours.station_id
    and mapping.start_time < hours.slot_hour + interval '1 hour'
    and (mapping.end_time is null or mapping.end_time >= hours.slot_hour + interval '1 hour')
join hourly_rain
    on hourly_rain.weather_station_id = mapping.weather_station_id
    and hourly_rain.slot_hour = hours.slot_hour
where rainfall >= 0
group by taipei_hour
order by taipei_hour
