{{config(materialized='table')}}
-- 一站一列：站號對到看得懂的站名和行政區。站名拿掉每一站都有的開頭 YouBike2.0_。
-- 哪一個名字是最新的，在 int_station_latest 決定；一站一列、約 1,700 列，每輪整張重建
select station_id,
       replace(station_name, 'YouBike2.0_', '') as station_name,
       station_area,
       last_ingested_at
from {{ref('int_station_latest')}}
