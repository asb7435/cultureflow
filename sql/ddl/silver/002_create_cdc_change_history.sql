CREATE TABLE IF NOT EXISTS cultureflow.silver.cdc_change_history (

    topic STRING NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,

    source_database STRING NOT NULL,
    source_table STRING NOT NULL,

    entity_id DECIMAL(20,0) NOT NULL,

    operation STRING NOT NULL,
    is_tombstone BOOLEAN NOT NULL,
    is_snapshot BOOLEAN,

    before_json STRING,
    after_json STRING,

    source_file STRING,
    source_position BIGINT,
    source_row INT,
    source_server_id BIGINT,

    source_event_at TIMESTAMP,
    connector_processed_at TIMESTAMP,
    kafka_timestamp TIMESTAMP,

    dq_status STRING NOT NULL,
    dq_warnings ARRAY<STRING>,

    bronze_ingested_at TIMESTAMP NOT NULL,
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
