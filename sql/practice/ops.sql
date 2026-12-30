-- ops 的表：管線自己的紀錄，不是 YouBike 的資料。schema 在 schemas.sql 建

-- ===== 進不了正式表的壞列（原 quarantine.sql） =====
-- store quarantine records for failed ingestion
create table ops.quarantine_records (
    source text not null,
    artifact_id int not null,
    row_index int not null,
    source_row jsonb not null,
    error_message text not null,
    run_id UUID,
    ingestion_time timestamptz not null default now(),
    unique(source, artifact_id, row_index)
);
