CREATE TABLE IF NOT EXISTS cultureflow.gold.daily_user_activity (
    activity_date DATE NOT NULL,

    daily_active_users BIGINT NOT NULL,

    search_count BIGINT NOT NULL,
    view_count BIGINT NOT NULL,
    click_count BIGINT NOT NULL,
    favorite_action_count BIGINT NOT NULL,
    unfavorite_action_count BIGINT NOT NULL,
    recommend_count BIGINT NOT NULL,

    total_activities BIGINT NOT NULL,
    matched_event_count BIGINT NOT NULL,
    missing_event_count BIGINT NOT NULL,
    missing_user_count BIGINT NOT NULL,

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
