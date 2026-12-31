{{config(
    materialized='incremental',
    unique_key=['station_id','slot_hour'],
    incremental_strategy='delete+insert',
    indexes=[{'columns': ['station_id', 'slot_hour'], 'unique': true}, {'columns': ['last_ingested_at']}]
)}}
-- 只讀 int：int 已經把有新資料的小時重算好了，這裡只挑出 int 這幾輪改過的列
{% if is_incremental() %}
with watermark as (
    -- 往回多撈 1 小時：晚 commit 的那一格（E23）讓 int 某個小時的 last_ingested_at 比 mart 最新的還早，不往回看就漏掉。
    -- 重複撈到的列是先刪再寫，不會重複。
    -- mart 還是空的（全新的資料庫）時 max 是 NULL，換成 -infinity 才會把 int 全部撈進來
    select coalesce(max(last_ingested_at) - interval '1 hour', '-infinity') as since
    from {{this}}
)
{% endif %}
Select station_id,slot_hour,min_rent_bikes,max_rent_bikes,avg_rent_bikes,
    min_return_bikes,max_return_bikes,avg_return_bikes,was_closed,last_ingested_at
from {{ref('int_station_hourly_availability')}}
{% if is_incremental() %}
-- 用 int 的 last_ingested_at 索引，只讀這幾輪改過的列
where last_ingested_at >= (select since from watermark)
{% endif %}
