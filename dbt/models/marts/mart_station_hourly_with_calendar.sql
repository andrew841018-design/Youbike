{{config(tags=['calendar'], materialized='table')}}

with youbike_merge as (
    select {{dbt_utils.star(ref('mart_station_hourly_youbike_merge'), except=['slot_hour'])}}
            ,extract(hour from (slot_hour at time zone 'Asia/Taipei'))::integer as local_hour
            ,(slot_hour at time zone 'Asia/Taipei')::date as local_date
    from {{ref('mart_station_hourly_youbike_merge') }} 
),
with_calendar as (
    select m.*,d.weekday,d.is_weekend,d.is_workday
            ,d.is_workday and(m.local_hour>=7 and m.local_hour<9 or m.local_hour>=17 and m.local_hour<19) as is_rush_hour
    from youbike_merge as m
    left join {{ref('dim_date') }} as d on m.local_date = d.local_date
)
select *
from with_calendar