{{ config(tags=['weather'], materialized='table') }}
-- 每個 YouBike 站的每組座標是一版 mapping：start_time 是這組座標第一次出現的 slot_time，end_time 是同一站下一組座標的 start_time（最新一版是 NULL，代表還在用）
-- 已知限制：站搬回舊座標時，搬回去之後那段會算進中間那一版（正式庫 10/05–11/30 沒發生過）
with nearest as(
    -- 第 2 步：每組站號＋座標配到的氣象站
    select station_id, latitude, longitude, weather_station_id
    from {{ref('int_station_weather_nearest')}}
),
youbike_station as(
    select station_id, latitude, longitude,slot_time
    from {{ref('stg_youbike_snapshot')}}
),
pair as(
    -- 每組站號＋座標一列；start_time 是這組座標第一次出現的 slot_time
    select station_id,latitude,longitude,min(slot_time) as start_time
    from youbike_station
    group by station_id,latitude,longitude
),
pair_with_end_time as (
    select *,lead(start_time) over (partition by station_id order by start_time) as end_time
    from pair
)
select r.station_id, r.latitude, r.longitude,
       r.start_time as start_time,
       r.end_time as end_time,
       n.weather_station_id
from pair_with_end_time r
-- 用站號＋經緯度三欄接第 2 步的結果；left join：第 2 步少了某組座標時，這一版照樣留下
left join nearest n
  on n.station_id = r.station_id and n.latitude = r.latitude and n.longitude = r.longitude
