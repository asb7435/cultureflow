CREATE NAMESPACE IF NOT EXISTS cultureflow.ops;

CREATE TABLE IF NOT EXISTS cultureflow.ops.etl_run_history (

    execution_id STRING NOT NULL,
    pipeline_run_id STRING NOT NULL,
    run_id STRING NOT NULL,

    pipeline_name STRING NOT NULL,
    task_name STRING NOT NULL,
    source_system STRING NOT NULL,
    target_table STRING,

    ingest_date DATE NOT NULL,
    status STRING NOT NULL,

    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,
    duration_seconds DOUBLE,

    input_count BIGINT,
    pass_count BIGINT,
    warning_count BIGINT,
    valid_count BIGINT,
    rejected_count BIGINT,

    insert_count BIGINT,
    update_count BIGINT,
    skip_count BIGINT,
    quarantine_count BIGINT,

    before_count BIGINT,
    after_count BIGINT,
    duplicate_count BIGINT,
    hash_mismatch_count BIGINT,

    error_type STRING,
    error_message STRING,
    metrics_json STRING,

    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL

)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.merge.mode' = 'copy-on-write'
);
