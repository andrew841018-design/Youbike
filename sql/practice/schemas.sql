-- 這個庫的 schema 都在這裡建；表的檔案只建表，所以要比所有表的檔案先跑
create schema if not exists ops;             -- 管線自己的紀錄：壞列、檢查結果
create schema if not exists production_dbt;  -- dbt 建的表
-- 給 bi_reader 的 grant 不放這裡：它留在 init.sql 最後一行，健康檢查看到它才知道 init 整個跑完
