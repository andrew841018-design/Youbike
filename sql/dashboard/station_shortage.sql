-- 圖 1 哪一站：最近 28 天，每一站有幾 % 的小時碰到過借不到車、還不了車，最常在幾點，列出最嚴重的 20 站
-- 借不到車＝那個小時至少有一次快照可借車輛是 0；還不了車＝至少有一次可停空位是 0
with latest as (
    select max(slot_hour) as latest_hour
    from production_dbt.mart_station_hourly
),
hours as (
    select station_id,
           slot_hour,
           extract(hour from slot_hour at time zone 'Asia/Taipei')::int as taipei_hour,
           min_rent_bikes = 0 as no_bike,
           min_return_bikes = 0 as no_dock
    from production_dbt.mart_station_hourly
    where slot_hour > (select latest_hour from latest) - interval '28 days'
      and not was_closed
),
shares as (
    select station_id,
           count(*) as hour_count,
           round(100.0 * count(*) filter (where no_bike) / count(*), 1) as no_bike_percent,
           mode() within group (order by taipei_hour) filter (where no_bike) as no_bike_most_often_at,
           round(100.0 * count(*) filter (where no_dock) / count(*), 1) as no_dock_percent,
           mode() within group (order by taipei_hour) filter (where no_dock) as no_dock_most_often_at
    from hours
    group by station_id
    -- 開不到一半時間的站不列：只開 8 小時、8 小時都沒車的站會變成 100%，排到第一名
    having count(*) * 2 >= (select count(distinct slot_hour) from hours)
)
select dim_station.station_name || '（' || dim_station.station_area || '）' as station,
       shares.no_bike_percent,
       shares.no_bike_most_often_at,
       shares.no_dock_percent,
       shares.no_dock_most_often_at,
       shares.hour_count
from shares
join production_dbt.dim_station on dim_station.station_id = shares.station_id
order by greatest(shares.no_bike_percent, shares.no_dock_percent) desc, shares.station_id
limit 20
