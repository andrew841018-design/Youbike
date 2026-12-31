-- public 的表（沒寫 schema 的表都在 public）。schema 在 schemas.sql 建

-- ===== YouBike 即時資料：原始回應、解析後的站點（原 raw_response.sql） =====
CREATE TABLE raw_bytes (
    id SERIAL PRIMARY KEY,
    body BYTEA NOT NULL,
    batch_id UUID UNIQUE NOT NULL,
    slot_time TIMESTAMPTZ UNIQUE NOT NULL,
    UNIQUE(batch_id, slot_time)
);
CREATE TABLE response (
    batch_id UUID NOT NULL,
    station_id TEXT NOT NULL CHECK(btrim(station_id) <> ''),
    foreign key (batch_id, slot_time) references raw_bytes (batch_id, slot_time),
    PRIMARY KEY(station_id, slot_time),
    station_name TEXT NOT NULL CHECK(btrim(station_name) <> ''),
    station_area TEXT NOT NULL CHECK(btrim(station_area) <> ''),
    latitude DOUBLE PRECISION NOT NULL CHECK(latitude >= -90 AND latitude <= 90),
    longitude DOUBLE PRECISION NOT NULL CHECK(longitude >= -180 AND longitude <= 180),
    quantity INTEGER Check(quantity >= 0) NOT NULL,
    available_rent_bikes INTEGER Check(available_rent_bikes >= 0) NOT NULL,
    available_return_bikes INTEGER Check(available_return_bikes >= 0) NOT NULL,
    station_active TEXT Check(station_active in ('0','1')),
    source_update_time TIMESTAMPTZ NOT NULL,
    slot_time TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- 每 30 分鐘的擷取和 dbt 都只要最新的一小段，沒有索引就要讀完整張表
CREATE INDEX response_slot_time_index ON response (slot_time);                                -- 擷取：寫入前先找這一格寫過沒有
CREATE INDEX response_ingested_at_index ON response (ingested_at);                            -- 新鮮度檢查、mart 找新進來的列
CREATE INDEX response_slot_hour_index ON response (date_trunc('hour', slot_time, 'UTC'));     -- mart 只重算有新資料的那幾個小時

-- ===== 每一輪抓取的執行紀錄（原 pipeline_runs.sql） =====
CREATE TABLE run_status (
    run_id UUID PRIMARY KEY,
    source TEXT NOT NULL CHECK(btrim(source) <> ''),
    slot_time TIMESTAMPTZ NOT NULL,
    status TEXT CHECK(status in ('missing','running','succeeded','failed')) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    error_code TEXT,
    inserted_count INTEGER CHECK(inserted_count >= 0) DEFAULT 0,
    skipped_count INTEGER CHECK(skipped_count >= 0) DEFAULT 0,
    rejected_count INTEGER CHECK(rejected_count >= 0) DEFAULT 0
);

-- ===== 天氣：原始回應、觀測（原 weather.sql） =====
CREATE TABLE weather (
    id SERIAL PRIMARY KEY,
    body BYTEA NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL default now()
    -- 正式庫例外（2026-12-31）：id 650 那份 raw 存進來時這欄被刪掉了，不知道何時抓到，照「不知道就留 NULL」留 NULL；
    -- 所以正式庫是 CHECK (ingested_at IS NOT NULL) NOT VALID（舊列不驗、新增與更新要有值），新建的庫照這裡 NOT NULL
);
CREATE TABLE weather_observation (
    raw_id INTEGER NOT NULL REFERENCES weather (id),
    station_id TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK(latitude >= -90 AND latitude <= 90),
    longitude DOUBLE PRECISION NOT NULL CHECK(longitude >= -180 AND longitude <= 180),
    publish_time TIMESTAMPTZ NOT NULL,
    observe_time TIMESTAMPTZ NOT NULL,
    -- 數值欄：不能是官方記號（-99、-98），記號沒被轉成 NULL、被當成數字存進來時擋下
    -- 記號欄：數值和記號剛好一個有值，數值是 NULL 時一定要有記號，有數值時記號要是 NULL
    temperature DOUBLE PRECISION CHECK (temperature NOT IN (-99, -98)),
    temperature_code TEXT CHECK ((temperature IS NULL) <> (temperature_code IS NULL)),
    humidity DOUBLE PRECISION CHECK (humidity NOT IN (-99, -98)),
    humidity_code TEXT CHECK ((humidity IS NULL) <> (humidity_code IS NULL)),
    wind_speed DOUBLE PRECISION CHECK (wind_speed NOT IN (-99, -98)),
    wind_speed_code TEXT CHECK ((wind_speed IS NULL) <> (wind_speed_code IS NULL)),
    pressure DOUBLE PRECISION CHECK (pressure NOT IN (-99, -98)),
    pressure_code TEXT CHECK ((pressure IS NULL) <> (pressure_code IS NULL)),
    rainfall_daily_cumulative DOUBLE PRECISION CHECK (rainfall_daily_cumulative NOT IN (-99, -98)),
    rainfall_code TEXT CHECK ((rainfall_daily_cumulative IS NULL) <> (rainfall_code IS NULL)),
    ingested_at TIMESTAMPTZ NOT NULL default now(),
    -- 一站一個觀測時間只有一列
    PRIMARY KEY(station_id, observe_time)
);

-- ===== 行事曆：原始檔、每日（原 calendar.sql） =====
CREATE TABLE calendar (
    id SERIAL PRIMARY KEY,
    year INTEGER NOT NULL,
    sha_256 CHAR(64) NOT NULL,
    source_url TEXT NOT NULL,
    body BYTEA NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL default now(),
    unique(year, sha_256)
);
CREATE TABLE calendar_day (
    raw_id INTEGER NOT NULL REFERENCES calendar (id),
    local_date DATE NOT NULL,
    is_day_off BOOLEAN NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL default now(),
    note TEXT,
    PRIMARY KEY(local_date)
);
