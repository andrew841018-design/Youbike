{{config(tags=['monthly'])}}
with int_station_hourly as (
    -- 對照組：從 stg 把整個歷史現算一次。int 已經是增量的表，拿 mart 跟 int 比抓不到 int 自己算錯
    select station_id, date_trunc('hour', slot_time, 'UTC') as slot_hour,
           min(available_rent_bikes) as min_rent_bikes, min(available_return_bikes) as min_return_bikes,
           bool_or(station_active = '0') as was_closed, max(ingested_at) as last_ingested_at
    from {{ref('stg_youbike_snapshot')}}
    group by station_id, date_trunc('hour', slot_time, 'UTC')
),
-- 這支由每月的 DAG 單獨跑，那時即時的 dbt 可能還在排隊、mart 還沒算到最新幾格。
-- 最近 1 天才載入的站點小時兩邊都不比，那一段由每輪都跑的 last_2_days 負責
just_loaded as (
    select station_id, slot_hour
    from int_station_hourly
    where last_ingested_at >= timestamptz '{{ run_started_at }}' - interval '1 day'
),
mart_station_hourly as (
    select *
    from {{ref('mart_station_hourly')}} as mart
    where not exists (
        select 1
        from just_loaded
        where just_loaded.station_id = mart.station_id and just_loaded.slot_hour = mart.slot_hour
    )
),
stg_youbike_snapshot as (
    select *
    from int_station_hourly as snapshot
    where not exists (
        select 1
        from just_loaded
        where just_loaded.station_id = snapshot.station_id and just_loaded.slot_hour = snapshot.slot_hour
    )
)
-- if return 0 means pass
(select *
from mart_station_hourly m
except
select *
from stg_youbike_snapshot s
)
union all
(
select *
from stg_youbike_snapshot s
except
select *
from mart_station_hourly m
)
