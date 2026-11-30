CREATE TABLE IF NOT EXISTS cultureflow.gold.event_engagement (
    event_key STRING NOT NULL,
    title STRING NOT NULL,
    district STRING,
    category STRING,

    view_count BIGINT NOT NULL,
    click_count BIGINT NOT NULL,
    current_favorite_count BIGINT NOT NULL,
    unique_engaged_users BIGINT NOT NULL,
    total_engagement_actions BIGINT NOT NULL,

    last_activity_at TIMESTAMP_NTZ,
    refreshed_at TIMESTAMP NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728',
    'write.merge.mode' = 'copy-on-write'
)
