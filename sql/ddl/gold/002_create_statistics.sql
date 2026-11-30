
CREATE TABLE IF NOT EXISTS
cultureflow.gold.region_statistics (

    as_of_date              DATE NOT NULL,
    district                STRING NOT NULL,

    total_event_count       BIGINT,
    ongoing_count           BIGINT,
    upcoming_count          BIGINT,

    free_count              BIGINT,
    paid_count              BIGINT,
    check_required_count    BIGINT,
    free_rate               DOUBLE,

    refreshed_at            TIMESTAMP

)
USING iceberg
COMMENT '기준일별 지역별 추천 가능 문화행사 통계'
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);


CREATE TABLE IF NOT EXISTS
cultureflow.gold.category_statistics (

    as_of_date              DATE NOT NULL,
    category                STRING NOT NULL,

    total_event_count       BIGINT,
    ongoing_count           BIGINT,
    upcoming_count          BIGINT,

    free_count              BIGINT,
    paid_count              BIGINT,
    check_required_count    BIGINT,
    free_rate               DOUBLE,

    refreshed_at            TIMESTAMP

)
USING iceberg
COMMENT '기준일별 카테고리별 추천 가능 문화행사 통계'
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);


CREATE TABLE IF NOT EXISTS
cultureflow.gold.price_statistics (

    as_of_date              DATE NOT NULL,
    category                STRING NOT NULL,

    total_event_count       BIGINT,
    free_count              BIGINT,
    paid_count              BIGINT,
    check_required_count    BIGINT,
    priced_event_count      BIGINT,

    avg_min_price           DOUBLE,
    avg_max_price           DOUBLE,
    min_paid_price          BIGINT,
    max_paid_price          BIGINT,

    refreshed_at            TIMESTAMP

)
USING iceberg
COMMENT '기준일별 카테고리별 문화행사 가격 통계'
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
