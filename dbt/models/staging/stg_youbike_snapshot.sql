Select station_id, slot_time, available_rent_bikes, available_return_bikes,
       station_name, station_area, latitude, longitude, station_active, ingested_at
from {{source('youbike','response')}}
