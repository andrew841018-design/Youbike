-- store quarantine records for failed ingestion
create schema if not exists ops;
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
