-- 圖上的資料到哪個小時（台北時間）
select to_char(max(slot_hour) at time zone 'Asia/Taipei', 'YYYY-MM-DD HH24:00') as data_until
from production_dbt.mart_station_hourly
