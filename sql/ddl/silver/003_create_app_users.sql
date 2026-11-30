CREATE TABLE IF NOT EXISTS cultureflow.silver.app_users (

    user_id DECIMAL(20,0) NOT NULL,

    user_name STRING,
    preferred_district STRING,
    is_active BOOLEAN,

    created_at TIMESTAMP_NTZ,
    updated_at TIMESTAMP_NTZ,

    is_deleted BOOLEAN NOT NULL,
    deleted_at TIMESTAMP,

    last_operation STRING NOT NULL,
    last_topic STRING NOT NULL,
    last_kafka_partition INT NOT NULL,
    last_kafka_offset BIGINT NOT NULL,

    last_source_file STRING,
    last_source_position BIGINT,
    last_source_row INT,
    last_source_event_at TIMESTAMP,

    dq_status STRING NOT NULL,
    dq_warnings ARRAY<STRING>,

    silver_processed_at TIMESTAMP NOT NULL

)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728',
    'write.merge.mode' = 'copy-on-write'
)
