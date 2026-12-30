-- 建帳號、資料庫和表。只有資料卷是空的那一次會跑（postgres 官方映像的規則）
-- 密碼用 \getenv 從環境變數讀，不寫在檔案裡
\getenv youbike_password YOUBIKE_APP_PASSWORD
\getenv airflow_password AIRFLOW_META_PASSWORD
\getenv metabase_password METABASE_META_PASSWORD
\getenv bi_password BI_READER_PASSWORD
create role youbike_app login password :'youbike_password';
create role airflow_meta_app login password :'airflow_password';
create role metabase_app login password :'metabase_password';
create role bi_reader login password :'bi_password';

create database youbike owner youbike_app;
create database airflow_meta owner airflow_meta_app;
create database metabase_meta owner metabase_app;
-- 預設每個帳號都能連每個資料庫、建暫存表；收回來，只留給擁有者。bi_reader 另外給 youbike 的連線
revoke all on database postgres from public;
revoke all on database youbike from public;
revoke all on database airflow_meta from public;
revoke all on database metabase_meta from public;
grant connect on database youbike to bi_reader;

\connect youbike
set role youbike_app;
-- 先建 schema，再照 schema 建表：一個 schema 一個檔
\i /sql/schemas.sql
\i /sql/public.sql
\i /sql/ops.sql

-- 跑 pytest 用的庫：整個照抄上面剛建好、還是空的 youbike，兩邊的表一定一樣
\connect postgres
create database youbike_test owner youbike_app template youbike;
revoke all on database youbike_test from public;

-- 健康檢查看的是這個檔的最後一行，新的東西要加在它前面
\connect youbike
set role youbike_app;
-- dbt 的表放在 production_dbt（schemas.sql 建的）。bi_reader 先能進這個 schema，能讀哪幾張表由 dbt 的 grants 給
grant usage on schema production_dbt to bi_reader;
