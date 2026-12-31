{{config(tags=['calendar'], materialized='table')}}
-- 一天一列。is_workday 怎麼算在 int_calendar_day；星期、週末、年月季在這裡從 local_date 算；note 是官方備註，原樣帶過來
-- weekday 用 isodow：1 是週一、7 是週日（dow 的週日是 0）
select local_date,
       extract(isodow from local_date)::int as weekday,
       extract(isodow from local_date) in (6, 7) as is_weekend,
       is_workday,
       extract(year from local_date)::int as year,
       extract(month from local_date)::int as month,
       extract(quarter from local_date)::int as quarter,
       note
from {{ref('int_calendar_day') }}
