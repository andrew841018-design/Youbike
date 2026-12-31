{{config(
    tags=['weather'],
    materialized='incremental',
    unique_key=['station_id','slot_hour'],
    incremental_strategy='delete+insert'
)}}
with youbike_hourly as(
    select *
    from {{ref('mart_station_hourly')}}
),
weather_mapping as(
    select station_id,weather_station_id,start_time,end_time
    from {{ref('int_station_weather_mapping')}}
),
weather_hourly as(
    select *
    from {{ref('int_weather_station_hourly')}}
),
merge as(
    select y.station_id,w1.weather_station_id,y.max_rent_bikes,y.min_rent_bikes,y.min_return_bikes,y.max_return_bikes,y.avg_rent_bikes,y.avg_return_bikes
    ,y.was_closed
    ,w1.slot_hour,w1.observe_time,w1.temperature,w1.humidity,w1.wind_speed,w1.pressure,w1.rainfall_daily_cumulative
    ,w1.rainfall_code,y.last_ingested_at as youbike_last_ingested_at,w1.ingested_at as weather_ingested_at
    from youbike_hourly y
    join weather_mapping w on w.station_id = y.station_id 
        and w.start_time < y.slot_hour + interval '1 hour'
        and (w.end_time is null or w.end_time >= y.slot_hour + interval '1 hour')
    join weather_hourly w1 on w1.weather_station_id = w.weather_station_id and y.slot_hour = w1.slot_hour
)
-- only show the update data
select *
from merge
{% if is_incremental() %}
where not exists (
    select 1
    from {{this}} t
    where t.station_id = merge.station_id and t.slot_hour = merge.slot_hour
        and t.youbike_last_ingested_at = merge.youbike_last_ingested_at
        and t.weather_ingested_at = merge.weather_ingested_at
)
{% endif %}
