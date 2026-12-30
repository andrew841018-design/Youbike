{{config(
    materialized='incremental',
    unique_key=['station_id','slot_hour'],
    incremental_strategy='delete+insert',
    indexes=[{'columns': ['station_id', 'slot_hour'], 'unique': true}, {'columns': ['last_ingested_at']}]
)}}
-- 一站一小時一列。存成表、每輪只重算有新資料的那幾個小時，mart 才能只讀這張、不用再去讀 stg
-- 寫在 if 裡面的 ref，dbt 自己找不到，要在這裡先講
-- depends_on: {{ ref('stg_youbike_snapshot') }}
{% if is_incremental() %}
with watermark as (
    -- 往回多撈 1 小時：兩格擷取可能同時在寫（E23），先開始的反而後 commit，它的 ingested_at 會比這張表最新的還早。
    -- 重複撈到的小時是先刪再寫，不會重複。
    -- 表還是空的（全新的資料庫）時 max 是 NULL，換成 -infinity 才會把來源全部撈進來
    select coalesce(max(last_ingested_at) - interval '1 hour', '-infinity') as since
    from {{this}}
),
changed_hours as (
    -- 哪幾個小時有新資料：用 ingested_at 的索引，只讀新進來的那幾千列
    select distinct date_trunc('hour', slot_time, 'UTC') as slot_hour
    from {{ref('stg_youbike_snapshot')}}
    where ingested_at >= (select since from watermark)
)
{% endif %}
Select station_id, date_trunc('hour', slot_time, 'UTC') as slot_hour,
       min(available_rent_bikes) as min_rent_bikes, min(available_return_bikes) as min_return_bikes,
       bool_or(station_active = '0') as was_closed, max(ingested_at) as last_ingested_at
from {{ref('stg_youbike_snapshot')}}
{% if is_incremental() %}
-- 這幾個小時整個重算（所有站、所有樣本）。要寫成 any(array(...))：寫成 in (子查詢) 或 join，資料庫用不到小時的索引
where date_trunc('hour', slot_time, 'UTC') = any(array(select slot_hour from changed_hours))
{% endif %}
group by station_id, date_trunc('hour', slot_time, 'UTC')
