-- 圖 2 的對帳：不經過 dbt，直接從來源表 response 和 calendar_day 重算一次
with hours as (
    select station_id,
           date_trunc('hour', slot_time) as slot_hour,
           min(available_rent_bikes) = 0 as no_bike,
           min(available_return_bikes) = 0 as no_dock
    from response
    where slot_time >= (select date_trunc('hour', max(slot_time)) - interval '671 hours' from response)
    group by station_id, date_trunc('hour', slot_time)
    having bool_and(station_active = '1')
)
-- nullif：沒有放假日（或上班日）時是空白，不會除以 0
select extract(hour from slot_hour at time zone 'Asia/Taipei')::int as taipei_hour,
       round(100.0 * count(*) filter (where no_bike and not is_day_off) / nullif(count(*) filter (where not is_day_off), 0), 1) as workday_no_bike_percent,
       round(100.0 * count(*) filter (where no_dock and not is_day_off) / nullif(count(*) filter (where not is_day_off), 0), 1) as workday_no_dock_percent,
       round(100.0 * count(*) filter (where no_bike and is_day_off) / nullif(count(*) filter (where is_day_off), 0), 1) as day_off_no_bike_percent,
       round(100.0 * count(*) filter (where no_dock and is_day_off) / nullif(count(*) filter (where is_day_off), 0), 1) as day_off_no_dock_percent
from hours
join calendar_day on calendar_day.local_date = (slot_hour at time zone 'Asia/Taipei')::date
group by taipei_hour
order by taipei_hour
