CREATE NAMESPACE IF NOT EXISTS cultureflow.gold;

CREATE TABLE IF NOT EXISTS
cultureflow.gold.event_recommendation (

    -- 행사 식별 정보
    event_key               STRING NOT NULL,
    source_system           STRING NOT NULL,
    source_event_id         STRING NOT NULL,

    -- 행사 기본 정보
    title                   STRING NOT NULL,
    category                STRING,
    district                STRING,
    venue                   STRING,
    organization            STRING,
    target_audience         STRING,

    -- 일정 정보
    start_date              DATE NOT NULL,
    end_date                DATE NOT NULL,
    schedule_text           STRING,
    event_status            STRING,
    days_until_start        INT,
    days_until_end          INT,

    -- 요금 정보
    fee_text                STRING,
    min_price               BIGINT,
    max_price               BIGINT,
    price_parse_status      STRING,
    price_type              STRING,
    is_price_searchable     BOOLEAN,

    -- 위치 정보
    latitude                DOUBLE,
    longitude               DOUBLE,
    is_location_available   BOOLEAN,

    -- 상세 정보 및 링크
    description             STRING,
    performers              STRING,
    program                 STRING,
    official_url            STRING,
    source_url              STRING,
    image_url               STRING,

    -- RAG 검색용 문서
    search_text             STRING,

    -- 데이터 품질 및 ETL 관리
    dq_status               STRING,
    dq_warnings             ARRAY<STRING>,
    source_hash             STRING,
    run_id                  STRING,
    as_of_date              DATE NOT NULL,
    refreshed_at            TIMESTAMP,

    -- Gold 배치 추적 정보
    gold_run_id             STRING
        COMMENT 'Gold 추천 마트를 생성한 배치 ID'

)
USING iceberg
COMMENT '진행 중 및 개최 예정 문화행사 추천용 데이터 마트'
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd'
);
