{{config(tags=['weather'])}}
Select station_id,latitude,longitude,observe_time,temperature,
humidity,wind_speed,pressure,rainfall_daily_cumulative,rainfall_code
,ingested_at
from {{source('weather','weather_observation')}}