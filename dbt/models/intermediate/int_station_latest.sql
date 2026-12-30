{{config(
    materialized='incremental',
    unique_key='station_id',
    incremental_strategy='delete+insert'
)}}
-- 一站一列：每一站最後一次出現時的站名和行政區（原始站名，前綴在 dim_station 拿掉）。已經拆掉的站也留著，歷史資料才查得到是哪一站
with changed_station as (
    -- 上次之後有載入新資料的站；第一次建的時候是全部
    select distinct station_id
    from {{ref('stg_youbike_snapshot')}}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(last_ingested_at), '-infinity') from {{this}})
    {% endif %}
)
select changed_station.station_id,
       latest.station_name,
       latest.station_area,
       latest.ingested_at as last_ingested_at
from changed_station
cross join lateral (
    -- 要拿時段最新的那一筆，不是剛載入的那一筆：重播舊的時段時，剛載入的是舊名字
    select station_name, station_area, ingested_at
    from {{ref('stg_youbike_snapshot')}} as snapshot
    where snapshot.station_id = changed_station.station_id
    order by slot_time desc
    limit 1
) as latest
