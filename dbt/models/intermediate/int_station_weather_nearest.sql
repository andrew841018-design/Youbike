{{ config(tags=['weather'], materialized='table') }}
-- 每組 YouBike 站點座標（站號＋經緯度）配 20 km 內最近的氣象站；同距離選站號小的；配不到：氣象站 NULL、unmatched
with youbike_station as (
    select distinct station_id, latitude, longitude
    from {{ref('stg_youbike_snapshot')}}
),
weather_station as (
    select distinct station_id, latitude, longitude
    from {{ref('stg_weather_observation')}}
),
pairs as (
    -- 每組站點座標配每個氣象站；用 left join on true：氣象站一個都沒有時，站點照樣留下來、標 unmatched
    select y.station_id, y.latitude, y.longitude,
           w.station_id as weather_station_id,
           2 * 6371 * asin(sqrt(
               power(sin(radians(w.latitude - y.latitude) / 2), 2)
             + cos(radians(y.latitude)) * cos(radians(w.latitude))
             * power(sin(radians(w.longitude - y.longitude) / 2), 2)
           )) as distance_km
    from youbike_station y
    left join weather_station w on true
),
ranked as (
    select *,
           row_number() over (partition by station_id, latitude, longitude
                              order by distance_km, weather_station_id) as rn
    from pairs
)
select station_id, latitude, longitude,
       case when distance_km <= 20 then weather_station_id end as weather_station_id,
       distance_km,
       case when distance_km <= 20 then 'matched' else 'unmatched' end as match_status
from ranked
where rn = 1
