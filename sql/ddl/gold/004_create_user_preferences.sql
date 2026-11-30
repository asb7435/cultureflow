CREATE TABLE IF NOT EXISTS cultureflow.gold.user_preferences (
    user_id DECIMAL(20,0) NOT NULL,
    preference_type STRING NOT NULL,
    preference_value STRING NOT NULL,

    view_count BIGINT NOT NULL,
    click_count BIGINT NOT NULL,
    current_favorite_count BIGINT NOT NULL,
    interaction_count BIGINT NOT NULL,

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
