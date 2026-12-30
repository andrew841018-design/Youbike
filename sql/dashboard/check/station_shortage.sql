-- 圖 1 的對帳：不經過 dbt，直接從來源表 response 重算一次
with snapshots as (
    select station_id,
           date_trunc('hour', slot_time) as slot_hour,
           available_rent_bikes,
           available_return_bikes,
           station_active
    from response
    where slot_time >= (select date_trunc('hour', max(slot_time)) - interval '671 hours' from response)  -- 28 天＝672 個小時，含最新這個
),
hours as (
    select station_id,
           slot_hour,
           min(available_rent_bikes) = 0 as no_bike,
           min(available_return_bikes) = 0 as no_dock
    from snapshots
    group by station_id, slot_hour
    having bool_and(station_active = '1')
),
shares as (
    select station_id,
           count(*) as hour_count,
           round(100.0 * count(*) filter (where no_bike) / count(*), 1) as no_bike_percent,
           mode() within group (order by extract(hour from slot_hour at time zone 'Asia/Taipei')::int) filter (where no_bike) as no_bike_most_often_at,
           round(100.0 * count(*) filter (where no_dock) / count(*), 1) as no_dock_percent,
           mode() within group (order by extract(hour from slot_hour at time zone 'Asia/Taipei')::int) filter (where no_dock) as no_dock_most_often_at
    from hours
    group by station_id
    having count(*) * 2 >= (select count(distinct slot_hour) from hours)
)
select newest.station_name || '（' || newest.station_area || '）' as station,
       shares.no_bike_percent,
       shares.no_bike_most_often_at,
       shares.no_dock_percent,
       shares.no_dock_most_often_at,
       shares.hour_count
from shares
cross join lateral (
    select substr(station_name, length('YouBike2.0_') + 1) as station_name, station_area
    from response
    where response.station_id = shares.station_id
    order by slot_time desc
    limit 1
) as newest
order by greatest(shares.no_bike_percent, shares.no_dock_percent) desc, shares.station_id
limit 20
