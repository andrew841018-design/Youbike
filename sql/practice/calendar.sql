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