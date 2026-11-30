CREATE TABLE IF NOT EXISTS cultureflow.bronze.cdc_events (

    topic STRING NOT NULL
        COMMENT 'Kafka topic name',

    kafka_partition INT NOT NULL
        COMMENT 'Kafka partition number',

    kafka_offset BIGINT NOT NULL
        COMMENT 'Kafka message offset',

    kafka_timestamp TIMESTAMP
        COMMENT 'Kafka message timestamp',

    kafka_timestamp_type INT
        COMMENT 'Kafka timestamp type',

    raw_key BINARY
        COMMENT 'Original Kafka message key',

    raw_value BINARY
        COMMENT 'Original Kafka message value',

    is_tombstone BOOLEAN NOT NULL
        COMMENT 'True when Kafka message value is null',

    micro_batch_id BIGINT NOT NULL
        COMMENT 'Spark streaming micro-batch ID',

    ingested_at TIMESTAMP NOT NULL
        COMMENT 'Bronze ingestion timestamp'

)
USING iceberg

TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728',
    'write.merge.mode' = 'copy-on-write'
)
