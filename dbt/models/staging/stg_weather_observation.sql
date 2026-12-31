{{config(tags=['weather'])}}
Select raw_id,station_id,latitude,longitude,publish_time,observe_time,temperature_code,temperature,
humidity,humidity_code,wind_speed,wind_speed_code,pressure,pressure_code,rainfall_daily_cumulative,rainfall_code
,ingested_at
from {{source('weather','weather_observation')}}