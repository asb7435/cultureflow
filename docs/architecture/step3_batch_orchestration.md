# Batch Orchestration & Reliability

## 1. Overview

CultureFlow의 Medallion Architecture 기반 배치
파이프라인을 Apache Airflow로 자동화하고,
재처리 및 장애 복구 기능을 검증하였다.

## 2. Technology Stack

- Apache Airflow 3.3.2
- PostgreSQL 16
- LocalExecutor
- Apache Spark 3.5.3
- Apache Iceberg 1.9.2
- MinIO
- Trino
- Python
- Docker Compose

## 3. Pipeline Architecture

    Airflow Scheduler
           |
    initialize_batch
           |
    collect_seoul_events
           |
      upload_bronze
           |
    bronze_to_silver
           |
      silver_to_gold
           |
    build_gold_statistics
           |
     validate_pipeline

Airflow는 HTTP 기반 Runner API를 통해
수집 및 Spark ETL 작업을 실행한다.

Docker Socket을 Airflow에 직접 마운트하지 않는다.
Runner는 허용된 Job만 실행하도록 제한한다.

## 4. Scheduling Policy

- Schedule: 0 6 * * *
- Timezone: Asia/Seoul
- Catchup: False
- Max Active Runs: 1
- Max Active Tasks: 1
- Task Execution Timeout: 12 minutes
- Collection Retry: 2
- Bronze Retry: 2
- Retry Delay: 5 minutes
- Spark ETL Retry: Disabled

수동 실행과 정기 실행의 배치 ID는
Airflow Run ID의 시각을 기준으로 생성한다.

동일 DAG Run의 재시도 과정에서는
Batch Run ID를 변경하지 않는다.

## 5. Reliability Design

### 5.1 Collection Recovery

- File Lock 기반 동일 배치 동시 실행 방지
- 임시 디렉터리 기반 수집
- 실패한 수집 데이터 별도 보존
- 완료 배치 재수집 방지
- SHA-256 기반 무결성 검증
- Manifest 기반 수집 완료 관리

수집 도중 장애가 발생하면 실패 데이터를
보존하고 동일 배치를 처음부터 수집한다.

### 5.2 Bronze Recovery

- 부분 적재 객체 재사용
- 누락 객체 재적재
- 기존 객체 충돌 감지
- 원격 데이터 SHA-256 검증
- 완료 배치 재적재 방지

모든 객체의 무결성 검증 완료 후
_SUCCESS.json을 Commit Marker로 생성한다.

### 5.3 Silver Idempotency

- Business Key 기반 Iceberg MERGE
- Source Hash 기반 변경 감지
- INSERT / UPDATE / SKIP 분류
- 변경 없는 데이터의 불필요한 MERGE 방지
- Watermark 기반 과거 배치 실행 차단
- 오류 데이터 Quarantine 처리

### 5.4 Gold Idempotency

- 추천 마트 전체 Overwrite
- 통계 마트 기준일별 Overwrite
- 이전 기준일 통계 보존
- gold_run_id 기반 배치 추적
- 추천 마트와 통계 마트 건수 검증

## 6. Observability

OPS ETL Run History 테이블에서 관리하는 정보:

- Execution ID
- Pipeline Run ID
- Batch Run ID
- Task Name
- Execution Status
- Started / Completed Timestamp
- Duration
- Input / Valid / Rejected Count
- Insert / Update / Skip Count
- Duplicate Count
- Error Information
- Metrics JSON

## 7. Test Results

| Test | Result |
|---|---|
| Collection Recovery | 7/7 PASS |
| Bronze Recovery | 4/4 PASS |
| Scheduler Retry Integration | 2 successful runs |
| Silver MERGE Idempotency | PASS |
| Gold Overwrite Replay | PASS |
| Stale Batch Protection | PASS |
| Gold Schema Consistency | 38/38 PASS |
| Final Manual End-to-End DAG | SUCCESS |

## 8. Final Execution Benchmark

Pipeline Run ID:

manual__2026-11-28T18:42:16.347405+00:00

Batch Run ID:

20261128T184216347405Z

Business Date: 2026-11-29

| Metric | Result |
|---|---:|
| Source Records | 19,794 |
| Silver Valid Records | 19,738 |
| Rejected Records | 56 |
| Gold Recommendation Records | 254 |
| Region Statistics Rows | 24 |
| Category Statistics Rows | 16 |
| Price Statistics Rows | 16 |
| Silver Duplicate Records | 0 |
| Gold Duplicate Records | 0 |
| Bronze to Silver | 27.233 sec |
| Silver to Gold | 13.287 sec |
| Gold Statistics | 19.898 sec |
| End-to-End DAG | 118.684 sec |

위 성능 수치는 로컬 WSL2 환경의
단일 배치 실행 결과이며 일반적인 처리 성능이나
운영 SLA를 보장하는 수치가 아니다.

## 9. Incident Analysis

### INC — Stale Initial Schedule

Problem:
CronTriggerTimetable에서 catchup=False를
설정했음에도 과거 최초 스케줄이 계산되었다.

Root Cause:
명시적인 start_date가 설정되어 있을 때
최근 과거 Cron 시각이 후보에 포함되었다.

Resolution:
최초 정기 실행 시각을 start_date로 지정하고,
Timetable 및 Metadata DB 반영을 검증하였다.

## 10. Known Limitations

- Spark 강제 종료 시 RUNNING 이력 복구 미구현
- Runner HTTP 응답 유실에 대한 상태 조회 미구현
- 다중 Writer 환경의 분산 잠금 미구현
- 통계 마트 3개 테이블 간 원자적 Commit 미보장
- 장기간 스케줄 중단 후 재개 정책 추가 검증 필요
- 실제 정기 스케줄 실행 성공 여부 미검증
- Iceberg REST Catalog 재시작 내구성 미검증
- 대규모 데이터 부하 테스트 미수행

검증된 Collection 및 Bronze Task에만
자동 Retry를 적용하였다.

## 11. Evidence

- docs/profiling/collection_recovery_test.txt
- docs/profiling/bronze_recovery_test.txt
- docs/profiling/gold_schema_test.txt
- docs/profiling/day3_final_validation.txt

