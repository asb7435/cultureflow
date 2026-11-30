ALTER TABLE cultureflow.gold.event_recommendation
ADD COLUMNS (
    gold_run_id STRING
    COMMENT 'Gold 추천 마트를 생성한 배치 ID'
);
