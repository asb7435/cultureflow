# CultureFlow — CDC Pipeline

## 1. 프로젝트 목적

MySQL에서 발생하는 사용자 행동 데이터를
Debezium과 Kafka를 통해 수집하고,
Apache Iceberg 기반 Medallion Architecture에 적재한다.

외부 문화행사 API 데이터와 내부 사용자 행동 데이터를
통합하여 분석 및 개인화 추천 서비스에 활용한다.

## 2. 기술 스택

| 영역 | 기술 | 버전 |
|---|---|---|
| Source Database | MySQL | 8.0 |
| CDC | Debezium | 2.7.3.Final |
| Message Broker | Apache Kafka | 3.7.0 |
| Data Processing | Apache Spark | 3.5.3 |
| Table Format | Apache Iceberg | 1.9.2 |
| Object Storage | MinIO | S3 Compatible |
| Query Engine | Trino | 484 |
| Orchestration | Apache Airflow | 3.3.2 |

## 3. 전체 아키텍처

```mermaid
flowchart TD

    MYSQL[(MySQL)]
    CDC[Debezium]
    KAFKA[Apache Kafka]
    STREAM[Spark Structured Streaming]

    MYSQL --> CDC
    CDC --> KAFKA
    KAFKA --> STREAM

    subgraph BRONZE[Bronze Layer]
        RAW[(CDC Events)]
    end

    subgraph SILVER[Silver Layer]
        HISTORY[(CDC Change History)]
        USERS[(App Users)]
        FAVORITES[(App Favorites)]
        ACTIVITY[(App User Events)]
        EVENTS[(Cultural Events)]
    end

    subgraph GOLD[Gold Layer]
        ENGAGEMENT[(Event Engagement)]
        PREFERENCES[(User Preferences)]
        DAILY[(Daily User Activity)]
    end

    STREAM --> RAW
    RAW --> HISTORY

    HISTORY --> USERS
    HISTORY --> FAVORITES
    HISTORY --> ACTIVITY

    API[Seoul Cultural Event API] --> EVENTS

    USERS --> ENGAGEMENT
    USERS --> PREFERENCES
    USERS --> DAILY

    FAVORITES --> ENGAGEMENT
    FAVORITES --> PREFERENCES

    ACTIVITY --> ENGAGEMENT
    ACTIVITY --> PREFERENCES
    ACTIVITY --> DAILY

    EVENTS --> ENGAGEMENT
    EVENTS --> PREFERENCES
    EVENTS --> DAILY

    ENGAGEMENT --> TRINO[Trino]
    PREFERENCES --> TRINO
    DAILY --> TRINO

    TRINO --> AI[AI Recommendation Service - Planned]

    AIRFLOW[Airflow Scheduler] -.-> STREAM
    AIRFLOW -.-> HISTORY
    AIRFLOW -.-> ENGAGEMENT
```

모든 Iceberg 테이블은 MinIO 기반 Object Storage에
저장되며 REST Catalog를 통해 관리된다.

## 4. 원천 데이터 모델

### users

- PK: user_id
- 사용자 이름
- 등록 선호 지역
- 사용자 활성 상태
- 생성 및 수정 시각

### favorites

- PK: favorite_id
- FK: user_id
- 행사 식별자: event_key
- UNIQUE: user_id + event_key
- 현재 즐겨찾기 상태 관리

### user_events

- PK: activity_id
- FK: user_id
- 행사 식별자: event_key
- 검색어
- 행동 발생 시각

지원 행동 유형:

- SEARCH
- VIEW
- CLICK
- FAVORITE
- UNFAVORITE
- RECOMMEND

외부 문화행사 데이터와 내부 사용자 데이터는
event_key를 통해 논리적으로 연결된다.

## 5. CDC 수집 설계

### MySQL

- Row-based Binary Log
- FULL Row Image
- utf8mb4 Character Set
- CDC 전용 계정
- 별도 Replication 권한

### Debezium

- Initial Snapshot 설정
- INSERT, UPDATE, DELETE 캡처
- DELETE Tombstone 메시지 지원
- Schema 포함 JSON 메시지
- Binlog Metadata 보존
- Unsigned BIGINT 정밀도 보존

### Kafka Topics

- cultureflow.cultureflow_app.users
- cultureflow.cultureflow_app.favorites
- cultureflow.cultureflow_app.user_events

개발 환경에서는 Topic별 단일 Partition을 사용한다.

## 6. Bronze Layer

### Target Table

cultureflow.bronze.cdc_events

### Grain

topic + kafka_partition + kafka_offset

### 저장 데이터

- Kafka Topic
- Partition
- Offset
- Timestamp
- Raw Key
- Raw Value
- Tombstone 여부
- Micro-Batch ID
- 적재 시각

### Checkpoint

s3a://checkpoints/cdc/kafka_to_bronze/v1/

### 처리 방식

Spark Structured Streaming의 AvailableNow 방식으로
현재 수집 가능한 Kafka 메시지를 증분 처리한다.

동일 Offset의 재처리를 방지하기 위해
Iceberg Insert-only MERGE를 사용한다.

동일 Topic, Partition, Offset에서 Payload가
달라지는 경우 오류로 처리한다.

### 설계 근거

Checkpoint만으로는 Iceberg Commit 이후
Checkpoint 기록 전에 장애가 발생하는 상황까지
중복 없는 적재를 보장하기 어렵다.

따라서 Checkpoint와 Target Key 기반 MERGE를
함께 사용하여 재처리 안전성을 확보한다.

## 7. Silver Layer

### 7.1 CDC Change History

Target:

cultureflow.silver.cdc_change_history

주요 처리:

- Debezium Envelope 파싱
- Operation 표준화
- Entity ID 변환
- Before/After JSON 보존
- Source Binlog Metadata 보존
- Timestamp 정규화
- 데이터 품질 검증
- Offset 기반 중복 제거

Operation:

| Debezium | Silver |
|---|---|
| c | INSERT |
| u | UPDATE |
| d | DELETE |
| r | SNAPSHOT |
| Null Value | TOMBSTONE |

### 7.2 Current State

Target Tables:

- cultureflow.silver.app_users
- cultureflow.silver.app_favorites
- cultureflow.silver.app_user_events

처리 기준:

- Entity PK 기준 MERGE
- 최신 Offset 우선 적용
- 이전 Offset 재처리 방지
- 동일 Offset Payload 충돌 검증
- Partition 일관성 검증
- Soft Delete

삭제된 Entity는 물리적으로 제거하지 않고
is_deleted와 deleted_at으로 관리한다.

Tombstone은 History에 보존하지만
Current State의 독립 Entity로 생성하지 않는다.

### 7.3 데이터 타입 변환

| MySQL / Debezium | Spark |
|---|---|
| BIGINT UNSIGNED | DECIMAL(20,0) |
| DATETIME(6) | TIMESTAMP_NTZ |
| Source Epoch Milliseconds | TIMESTAMP |
| BOOLEAN | BOOLEAN |

MySQL DATETIME은 지역 시각을 보존하고,
Debezium Source Timestamp는 실제 Epoch 시각을
보존하도록 구분한다.

### 7.4 데이터 품질

- PK 누락 검증
- Kafka Offset 중복 검증
- Before/After PK 일치 검증
- Operation별 Payload 검증
- JSON Schema 검증
- 한글 Encoding 이상 탐지
- 동일 Offset Payload 충돌 검증

기존 한글 손상 테스트 데이터는
Bronze 및 History 원본에 보존하고
품질 WARNING으로 관리한다.

## 8. Gold Layer

### 8.1 Event Engagement

Target:

cultureflow.gold.event_engagement

Grain: event_key

Metrics:

- view_count
- click_count
- current_favorite_count
- unique_engaged_users
- total_engagement_actions
- last_activity_at

사용자 행동과 즐겨찾기 데이터를 각각
사전 집계한 뒤 행사 데이터와 결합한다.

이를 통해 다대다 JOIN에 따른 Fan-out을 방지한다.

LEFT JOIN을 통해 행동이 없는 행사도 유지한다.

total_engagement_actions는 조회, 클릭,
현재 즐겨찾기 수를 합산한 복합 지표다.

### 8.2 User Preferences

Target:

cultureflow.gold.user_preferences

Grain:

user_id + preference_type + preference_value

Dimensions:

- DISTRICT
- CATEGORY

사용자의 조회, 클릭, 현재 즐겨찾기 데이터를
기반으로 선호도를 산출한다.

등록 선호 지역과 행동 기반 선호 지역은
서로 다른 의미를 가지므로 구분한다.

NULL 및 공백 차원은 집계에서 제외하고
제외 건수를 기록한다.

### 8.3 Daily User Activity

Target:

cultureflow.gold.daily_user_activity

Grain: activity_date

Metrics:

- Daily Active Users
- Search Count
- View Count
- Click Count
- Favorite Action Count
- Unfavorite Action Count
- Recommend Count
- Total Activities
- Matched Event Count
- Missing Event Count
- Missing User Count

과거 행동 통계를 보존하기 위해 현재 사용자의
활성 상태만으로 과거 행동을 제거하지 않는다.

## 9. Airflow Orchestration

### Batch DAG

DAG ID:

cultureflow_bronze_silver

Schedule:

0 6 * * *

### CDC DAG

DAG ID:

cultureflow_cdc_pipeline

Schedule:

*/15 * * * *

Timezone:

Asia/Seoul

### CDC Task Sequence

1. initialize_cdc
2. kafka_to_bronze
3. bronze_to_silver_cdc
4. silver_cdc_current_state
5. build_event_engagement
6. build_user_preferences
7. build_daily_user_activity
8. validate_execution

### 운영 설정

- Catchup: False
- Max Active Runs: 1
- Max Active Tasks: 1
- Task Timeout: 12 minutes
- Runner Timeout: 600 seconds

### Spark Runner

- HTTP API
- Bearer Token Authentication
- Job Allowlist
- Batch Jobs: 3
- CDC Jobs: 6
- Process Group Timeout Handling
- Runner-level Lock

### Airflow Shared Pool

Pool Name:

cultureflow_spark

Slots: 1

Batch DAG와 CDC DAG의 Spark 작업이
동시에 실행되지 않도록 제어한다.

단, DAG 전체 단위의 트랜잭션 격리를
보장하는 구조는 아니다.

## 10. 멱등성 및 장애 복구

### Bronze

Iceberg Commit 직후 의도적으로 장애를 발생시킨다.

동일 Checkpoint로 재실행했을 때 이미 적재된
Offset을 SKIP하고 중복이 발생하지 않음을 검증했다.

### Silver

Users 테이블 Commit 직후 의도적으로 예외를 발생시킨다.

재실행 시 Users는 SKIP하고 Favorites와
User Events의 미반영 변경을 처리했다.

최종 MySQL 및 Silver 데이터의
컬럼 단위 불일치는 0건이었다.

### Gold

동일 Silver 데이터를 재집계했을 때
업무 지표가 동일함을 검증했다.

refreshed_at은 실행 시각 메타데이터이므로
업무 데이터 멱등성 비교에서 제외한다.

### Pipeline

단계별 실패 시 후속 작업을 실행하지 않는다.

Bronze 및 Silver의 재처리 안전성을 이용해
전체 파이프라인 재실행이 가능하도록 설계했다.

## 11. 실제 검증 결과

검증일: 2026-11-29

### Final Dataset Counts

| Dataset | Rows |
|---|---:|
| Bronze CDC | 25 |
| Silver Change History | 25 |
| Silver Current State | 13 |
| Active Current State | 9 |
| Deleted Current State | 4 |
| Gold Event Engagement | 19738 |
| Gold User Preferences | 4 |
| Gold Daily User Activity | 1 |

### Source Reconciliation

| Table | MySQL | Silver | Mismatch |
|---|---:|---:|---:|
| Users | 2 | 2 | 0 |
| Favorites | 1 | 1 | 0 |
| User Events | 6 | 6 | 0 |

### Gold Metrics

| Metric | Value |
|---|---:|
| Search Count | 1 |
| View Count | 1 |
| Click Count | 3 |
| Favorite Action Count | 1 |
| Current Favorites | 1 |
| Total Activities | 6 |
| Missing Users | 0 |
| Missing Events | 0 |

사용자 행동 데이터는 합성 테스트 데이터다.

### Execution Performance

| Execution | Seconds | Result |
|---|---:|---|
| Standalone Replay | 167.961 | SUCCESS |
| Incremental E2E | 180.581 | SUCCESS |
| Airflow Manual Run | 169.214857 | SUCCESS |
| Airflow Scheduled Run | 371.777379 | SUCCESS |

정기 실행 측정 시간에는 DAG 일시 정지와
재개 시간이 포함되어 있다.

따라서 순수 Spark 처리 성능이나
End-to-End 서비스 지연 시간과는 구분한다.

### Test Results

| Test | Result |
|---|---|
| Bronze Offset Idempotency | PASS |
| Checkpoint Restart | PASS |
| Iceberg Commit Recovery | PASS |
| Offset Payload Conflict | PASS |
| Silver History Replay | PASS |
| Stale Event Protection | PASS |
| Partial Commit Recovery | PASS |
| MySQL Silver Reconciliation | PASS |
| Gold SQL Reconciliation | 7/7 PASS |
| Spark Transformation | 8/8 PASS |
| CDC Gold End-to-End | PASS |
| Airflow Manual Run | 8/8 PASS |
| Airflow Scheduled Run | 8/8 PASS |

## 12. 장애 해결 사례

### INC-005 — MySQL Timezone

문제:

JDBC에서 KST Timezone을 인식하지 못함.

해결:

database.connectionTimeZone을
Asia/Seoul로 명시했다.

### INC-006 — Character Encoding

문제:

MySQL Client Character Set으로 인해
한글 데이터가 손상됨.

해결:

MySQL CLI의 Character Set을 utf8mb4로
명시하고 CDC 데이터를 재검증했다.

### INC-008 — Spark Session Scope

문제:

foreachBatch에서 생성한 Temporary View를
다른 SparkSession에서 참조함.

해결:

Micro-Batch DataFrame과 동일한
SparkSession에서 MERGE를 실행했다.

### INC-009 — Iceberg Test Table

문제:

CREATE TABLE LIKE 기반 테스트 테이블
생성 과정에서 호환성 오류 발생.

해결:

기존 DDL을 이용하여 독립적인
테스트 테이블을 생성했다.

### INC-010 — Schema Validation

문제:

수동으로 정의한 기대 컬럼 수와
실제 스키마가 불일치함.

해결:

컬럼명, 순서, 데이터 타입,
Nullable 여부를 비교하는 방식으로 개선했다.

### INC-011 — Airflow API Compatibility

문제:

Airflow 3.3.2에서 기존 DagBag 생성자의
include_examples 인자를 지원하지 않음.

해결:

설치된 API Signature를 확인하고
지원되는 인자로 DAG 검증을 수행했다.

### INC-012 — Scheduled Run Overlap

문제:

CDC 수동 실행 검증 중 정기 DAG Run이
생성되어 테스트 종료 조건에서 Assertion 발생.

해결:

기존 수동 실행 성공 상태를 확인하고
정기 DAG Run을 정상적으로 완료했다.

Airflow Metadata DB에서 실제 Pause 상태와
Task 실행 결과를 검증했다.

이는 해당 실행의 복구 결과이며,
향후 스케줄 중첩 방지 로직 개선은 별도 과제다.

## 13. 설계상 한계 및 개선 방향

### 현재 한계

- Single-node 개발 환경
- Kafka Topic별 단일 Partition
- 분산 Writer Lock 미구현
- 다중 테이블 원자적 Commit 미보장
- Silver History 전체 조회
- Gold 전체 재집계 및 Overwrite
- 데이터 변경이 없는 실행에서도 Gold 갱신
- 상시 Streaming이 아닌 AvailableNow 방식
- Airflow Task 단위 동시 실행 제어
- 수동 Runner와 Airflow Lock 미공유
- 장기간 연속 스케줄 검증 미수행
- 운영 환경 수준의 TLS 및 인증 미구축
- 대용량 부하 테스트 미수행
- Iceberg Catalog 장애 복구 미검증
- 사용자 행동 데이터는 합성 데이터

### 개선 방향

- 변경 Entity 기반 증분 처리
- CDC Offset 및 Watermark 관리 고도화
- Gold 증분 집계
- 데이터 변경이 없는 경우 Gold 갱신 생략
- Iceberg Snapshot 만료 및 Compaction
- Monitoring 및 Alerting
- 분산 실행 제어
- End-to-End 데이터 갱신 지연 측정
- CDC 처리량 및 장애 복구 성능 테스트

## 14. 검증 증빙

- docs/profiling/mysql_cdc_test.txt
- docs/profiling/app_cdc_test.txt
- docs/profiling/bronze_cdc_idempotency_test.txt
- docs/profiling/cdc_commit_recovery_test_v2.txt
- docs/profiling/silver_cdc_idempotency_test.txt
- docs/profiling/mysql_silver_reconciliation.txt
- docs/profiling/silver_incremental_final.txt
- docs/profiling/gold_cdc_reconciliation.txt
- docs/profiling/gold_cdc_transformations_test.txt
- docs/profiling/cdc_pipeline_execution.txt
- docs/profiling/cdc_gold_e2e_test.txt
- docs/profiling/airflow_cdc_deployment_recovery.txt
- docs/profiling/airflow_cdc_scheduled_test.txt

## 15. 결론

MySQL 변경 데이터를 Debezium과 Kafka로 수집하고
Spark 및 Iceberg 기반 Medallion Architecture에
반영하는 CDC 파이프라인을 구축했다.

단순 적재뿐 아니라 데이터 정합성, 멱등성,
순서 역전 방지, Soft Delete, 장애 복구,
Gold 분석 마트 집계까지 검증했다.

Airflow를 통해 15분 주기의 자동화 구조를
구축하고 수동 및 정기 실행에 성공했다.

다음 단계에서는 Trino, Qdrant, LangChain,
Ollama를 활용하여 AI 문화행사 추천 서비스를 구축한다.
