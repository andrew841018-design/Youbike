with start_time as (
    select max(ingested_at)-interval '2 days' as since
    from {{ref('stg_youbike_snapshot')}}
),
changed_hours as (
    select distinct date_trunc('hour', slot_time, 'UTC') as slot_hour
    from {{ref('stg_youbike_snapshot')}}
    where ingested_at >= (select since from start_time)
),
int_station_hourly as (
    -- 對照組：從 stg 現算這兩天有新資料的小時。int 已經是增量的表，拿 mart 跟 int 比抓不到 int 自己算錯，所以這裡刻意再算一次
    -- 只算這幾個小時，不用把整張歷史都分組一次
    select station_id, date_trunc('hour', slot_time, 'UTC') as slot_hour,
           min(available_rent_bikes) as min_rent_bikes, min(available_return_bikes) as min_return_bikes,
           bool_or(station_active = '0') as was_closed, max(ingested_at) as last_ingested_at
    from {{ref('stg_youbike_snapshot')}}
    where date_trunc('hour', slot_time, 'UTC') = any(array(select slot_hour from changed_hours))
    group by station_id, date_trunc('hour', slot_time, 'UTC')
),
-- 擷取和 dbt 會同時跑（E23）：mart 算完之後才寫進來的那一格，int 看得到、mart 還沒有，不是資料錯。
-- 這次 dbt 開始前 1 小時起才載入的站點小時，兩邊都先不比，之後的輪次會比到
just_loaded as (
    select station_id, slot_hour
    from int_station_hourly
    where last_ingested_at >= timestamptz '{{ run_started_at }}' - interval '1 hour'
),
mart_station_hourly as (
    select *
    from {{ref('mart_station_hourly')}} as mart
    where last_ingested_at >= (select since from start_time)
        and not exists (
            select 1
            from just_loaded
            where just_loaded.station_id = mart.station_id and just_loaded.slot_hour = mart.slot_hour
        )
),
stg_youbike_snapshot as (
    select *
    from int_station_hourly as snapshot
    where last_ingested_at >= (select since from start_time)
        and not exists (
            select 1
            from just_loaded
            where just_loaded.station_id = snapshot.station_id and just_loaded.slot_hour = snapshot.slot_hour
        )
)
(select *
from mart_station_hourly m
except
select *
from stg_youbike_snapshot s
)
union all
(select *
from stg_youbike_snapshot s
except
select *
from mart_station_hourly m
)
