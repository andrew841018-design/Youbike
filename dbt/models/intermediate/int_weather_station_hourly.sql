{{ config(tags=['weather']) }}
with obs as(
    select station_id as weather_station_id,observe_time,temperature,humidity,wind_speed,pressure,
        rainfall_daily_cumulative,rainfall_code,ingested_at
    from {{ref('stg_weather_observation')}}
),
hourly as(
    -- 最早到最晚觀測的整點，每小時一列（跟 int_station_hourly_availability 一樣用 UTC 取整點）
    select generate_series(date_trunc('hour', min(observe_time), 'UTC'),
        date_trunc('hour', max(observe_time), 'UTC'),interval '1 hour') as slot_hour
    from obs
),
obs_hourly as(
    -- 每筆觀測接上範圍包含它的小時（slot_hour 到小時結束、兩端都算），只留接得到的（inner join）；整點那筆會同時接上前後兩個小時
    select o.weather_station_id, h.slot_hour, o.observe_time, o.temperature, o.humidity, o.wind_speed, o.pressure,
        o.rainfall_daily_cumulative, o.rainfall_code,o.ingested_at,
        row_number() over (partition by o.weather_station_id, h.slot_hour order by o.observe_time desc) as rn
    from hourly h
    join obs o
        on o.observe_time >= h.slot_hour
        and o.observe_time <= h.slot_hour + interval '1 hour'
)
select weather_station_id, slot_hour, observe_time, temperature, humidity, wind_speed, pressure,
    rainfall_daily_cumulative, rainfall_code,ingested_at
from obs_hourly
where rn = 1
