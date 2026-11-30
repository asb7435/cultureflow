
CREATE NAMESPACE IF NOT EXISTS cultureflow.silver;

CREATE TABLE IF NOT EXISTS cultureflow.silver.events (

    -- 식별 정보
    event_key           STRING NOT NULL
        COMMENT '원천 시스템별 행사 업무 키',
    source_system       STRING NOT NULL
        COMMENT '원천 시스템 코드',
    source_event_id     STRING NOT NULL
        COMMENT '원천 행사 식별자',

    -- 행사 기본 정보
    title               STRING NOT NULL,
    category            STRING,
    district            STRING,
    venue               STRING,
    organization        STRING,
    target_audience     STRING,

    -- 일정 정보
    start_date          DATE NOT NULL,
    end_date            DATE NOT NULL,
    registered_date     DATE,
    date_text           STRING,
    schedule_text       STRING,

    -- 요금 정보
    is_free             BOOLEAN,
    min_price           BIGINT,
    max_price           BIGINT,
    fee_text            STRING,
    price_parse_status  STRING,

    -- 상세 정보
    performers          STRING,
    program             STRING,
    description         STRING,
    theme               STRING,
    ticket_type         STRING,
    contact             STRING,

    -- 위치 및 링크
    latitude            DOUBLE,
    longitude           DOUBLE,
    official_url        STRING,
    source_url          STRING,
    image_url           STRING,

    -- ETL 관리 정보
    source_hash         STRING NOT NULL,
    run_id              STRING NOT NULL,
    ingested_at         TIMESTAMP,
    processed_at        TIMESTAMP,

    -- 데이터 품질 관리
    dq_status           STRING,
    dq_warnings         ARRAY<STRING>

)
USING iceberg
COMMENT '문화행사 표준화 및 품질 검증 완료 데이터'
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '134217728',
    'write.merge.mode' = 'copy-on-write'
);
