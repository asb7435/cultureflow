# CultureFlow STEP 5

## RAG 및 AI 추천 서비스 기술 문서

- 프로젝트명: CultureFlow
- 서비스명: 컬처링크 (Culture Link)
- 슬로건: 당신의 취향과 서울의 문화를 잇다.
- 문서 생성일: 2026-11-30T02:12:49.294686+09:00
- 데이터 기준일: 2026-11-30
- 검증 배치 ID: 20261129T165940874967Z
- 구현 범위: TASK-034 ~ TASK-047

본 문서는 개발 환경의 실제 테스트 결과를 기반으로 작성했다.
실서비스 SLA 및 추천 정확도를 보증하는 문서는 아니다.

## 1. 프로젝트 개요

CultureFlow는 서울시 문화행사 데이터를 수집하고
사용자 검색 조건 및 취향에 적합한 행사를 추천하는
데이터 엔지니어링 기반 AI 서비스다.

### 주요 구현 목표

- Medallion Architecture 기반 데이터 처리
- 정형 데이터와 의미 검색 결합
- 사용자 행동 기반 개인화
- CDC 기반 분석 마트 갱신
- 증분 벡터 인덱싱
- 출처 기반 AI 추천 응답
- Airflow 파이프라인 자동화

## 2. 전체 시스템 아키텍처

```mermaid
flowchart TD
    API[Seoul Cultural Events API]
    AF[Airflow Daily Batch]
    B[MinIO Bronze]
    S[Iceberg Silver]
    G[Iceberg Gold]
    T[Trino]
    V[Vector Sync Runner]
    Q[Qdrant]
    O[Ollama BGE-M3]
    H[Hybrid Retriever]
    P[Personalized Ranker]
    R[LangChain RAG]
    L[Ollama Qwen2.5]
    UI[Streamlit Culture Link]
    M[MySQL]
    D[Debezium]
    K[Kafka]
    C[Spark CDC Processing]
    F[Gold Personalization Features]

    AF --> API
    API --> B
    B --> S
    S --> G
    G --> T
    T --> V
    V --> O
    O --> V
    V --> Q
    UI --> R
    R --> P
    P --> H
    H --> T
    H --> Q
    F --> P
    R --> L
    L --> R
    R --> UI
    UI --> M
    M --> D
    D --> K
    K --> C
    C --> F
```

### 기술 스택

| 계층 | 기술 |
| --- | --- |
| Object Storage | MinIO |
| Table Format | Apache Iceberg |
| Data Processing | Apache Spark |
| SQL Query Engine | Trino |
| CDC | MySQL, Debezium, Kafka |
| Vector Database | Qdrant |
| Embedding | BGE-M3 |
| LLM | Qwen2.5 1.5B |
| AI Framework | LangChain |
| Service UI | Streamlit |
| Orchestration | Apache Airflow |
| Infrastructure | Docker Compose |

## 3. Hybrid Search

### 검색 처리 순서

1. 자연어 검색 조건 파싱
2. Trino 기반 정형 후보 조회
3. Gold와 Qdrant 데이터 버전 대조
4. 후보 Event Key 대상 벡터 검색
5. 의미 검색 결과 및 순위 구성
6. 개인화 재정렬
7. 출처 기반 AI 응답 생성

Trino를 정형 검색 조건의 기준 데이터로 사용한다.
지역, 카테고리, 가격 및 행사 기간을 먼저 적용한 후
Qdrant에서 의미적 유사도를 계산한다.

벡터 데이터 불일치 또는 검색 실패 시
허용된 경우 정형 검색으로 대체한다.

### 주요 모듈

- src/rag/query_parser.py
- src/rag/search_filters.py
- src/rag/trino_retriever.py
- src/rag/qdrant_retriever.py
- src/rag/hybrid_retriever.py

## 4. 벡터 증분 동기화

### 벡터 스키마

- Collection: cultureflow_events_v1
- Embedding model: bge-m3:latest
- Vector dimension: 1024
- Distance metric: Cosine
- Point ID: Event Key 기반 UUID v5

### 변경 분류

| 변경 유형 | 처리 방식 |
| --- | --- |
| INSERT | 신규 임베딩 생성 및 삽입 |
| VECTOR_UPDATE | 임베딩 변경 및 갱신 |
| PAYLOAD_UPDATE | 기존 벡터 보존 및 Payload 갱신 |
| DELETE | 추천 대상에서 제외된 Point 삭제 |
| SKIP | 변경 없는 Point 유지 |

Content Hash와 Embedding Hash를 이용하여
임베딩 변경과 메타데이터 변경을 구분한다.

### 데이터 정합성 및 복구

- Source Fingerprint 비교
- Point ID 및 Payload 전수 검증
- 벡터 차원 및 유효성 검증
- 동기화 도중 원천 데이터 변경 감지
- Host와 Container 간 공유 파일 잠금
- 부분 커밋 장애 이후 재동기화
- 동일 배치 Replay 및 멱등성 검증

### 주요 모듈

- src/rag/index_gold_events.py
- src/rag/sync_gold_events.py
- src/runner/vector_runner.py
- src/runner/vector_job.py

### 4.1 실제 증분 동기화 결과

| 측정 항목 | 실측값 |
| --- | --- |
| 이전 Point 수 | 254 |
| 이후 Point 수 | 232 |
| 신규 삽입 | 0 |
| 삭제 | 22 |
| 벡터 변경 | 0 |
| Payload 변경 | 232 |
| 기존 벡터 보존 | 232 |
| 동일 Embedding Hash 벡터 보존 | 232 |

### 4.2 동일 배치 재실행 결과

| 측정 항목 | 실측값 |
| --- | --- |
| 첫 실행 시간(초) | 5.264 |
| 재실행 시간(초) | 4.776 |
| 재실행 INSERT | 0 |
| 재실행 DELETE | 0 |
| 재실행 벡터 변경 | 0 |
| 재실행 Payload 변경 | 0 |
| Fingerprint 동일 | PASS |

변경 없는 데이터의 재임베딩을 방지하고,
Payload 갱신과 벡터 갱신을 독립적으로 처리한다.

전체 재임베딩 대비 실제 시간 단축률은
비교 벤치마크를 수행하지 않았으므로 산정하지 않는다.

## 5. 개인화 추천 알고리즘

### 5.1 추천 점수

Recommendation Score =
0.7 x Semantic Score +
0.2 x Preference Score +
0.1 x Engagement Score

### 5.2 사용자 행동 가중치

| 행동 | 가중치 |
| --- | --- |
| VIEW | 1 |
| CLICK | 2 |
| 현재 FAVORITE | 3 |

지역과 카테고리 선호도를 계산하고
행사 인기도와 결합하여 검색 결과를 재정렬한다.

신규 사용자와 비로그인 사용자에게는
프로필 또는 의미 검색 기반 결과를 제공한다.

### 5.3 실제 피드백 루프 검증

| 항목 | 검증 결과 |
| --- | --- |
| 대상 행사 | SEOUL_160249 |
| 이전 모드 | PROFILE_BASED |
| 이후 모드 | BEHAVIOR_BASED |
| 추천 점수 변화 | 0.30000000000000004 |
| 개인 선호도 기여 | 0.2 |

위 결과는 합성 사용자 행동 기반 기능 검증이다.
실제 사용자 CTR, 전환율 및 추천 정확도 향상을
입증하는 온라인 실험 결과는 아니다.

### 주요 모듈

- src/rag/feature_repository.py
- src/rag/personalized_ranker.py

## 6. LLM 응답 생성 및 검증

LangChain과 Ollama를 이용하여
검색 결과에 기반한 추천 응답을 생성한다.

### 출력 검증 정책

- 구조화된 JSON 응답
- Pydantic 기반 스키마 검증
- 허용되지 않은 Citation ID 차단
- 중복 Citation 차단
- 검색 결과와 응답 순서 일치 확인
- 허용된 추천 이유만 사용
- 검증 실패 시 결정적 템플릿 사용

검증되지 않은 LLM 자유 생성 문장을
사용자에게 그대로 노출하지 않는다.

### 주요 모듈

- src/rag/context_builder.py
- src/rag/response_validator.py
- src/rag/rag_chain.py

이 구조는 출력 근거를 통제하기 위한 장치이며,
모든 모델 오류를 제거하는 보장은 아니다.

## 7. 사용자 서비스

Streamlit 기반 컬처링크 서비스를 구현했다.

### 주요 기능

- 자연어 문화행사 검색
- 추천 행사 및 공식 링크 표시
- 행사 포스터 조회
- 회원가입 및 로그인
- Argon2id 비밀번호 해싱
- 로그인 실패 횟수 제한
- 세션 만료 및 로그아웃
- 사용자별 채팅 저장 및 복원
- 채팅 제목 변경 및 삭제
- 즐겨찾기 저장 및 취소
- 계정별 데이터 접근 격리
- 사용자 행동 기록

### MySQL 서비스 테이블

| 테이블 | 목적 |
| --- | --- |
| users | 사용자 기본 정보 |
| auth_accounts | 인증 정보 |
| auth_login_attempts | 로그인 실패 제어 |
| conversations | 채팅 세션 |
| chat_messages | 사용자 및 AI 메시지 |
| favorites | 즐겨찾기 |
| user_events | 사용자 행동 |

인증 정보와 채팅 관련 테이블은
CDC 수집 대상에서 제외한다.

사용자 행동 수집 과정에서 원본 검색 문장은
user_events.search_query에 기록하지 않는다.

채팅 메시지는 별도의 서비스 저장소에 저장된다.

## 8. CDC 기반 개인화 피드백 루프

```mermaid
flowchart LR
    A[User Activity]
    B[MySQL]
    C[Debezium]
    D[Kafka]
    E[Bronze CDC]
    F[Silver Change History]
    G[Silver Current State]
    H[Gold Features]
    I[Personalized Ranker]

    A --> B --> C --> D --> E --> F --> G --> H --> I
```

### Gold 분석 마트

| 마트 | 역할 |
| --- | --- |
| gold.event_engagement | 행사별 사용자 참여 지표 |
| gold.user_preferences | 사용자 지역 및 카테고리 선호도 |
| gold.daily_user_activity | 일별 사용자 활동 통계 |

### 검증 범위

- MySQL과 Kafka 이벤트 대조
- Kafka와 Bronze CDC 이력 대조
- Bronze와 Silver Change History 대조
- Silver Current State 재구성
- Soft Delete 처리
- Gold 집계 정합성
- 행동 데이터 기반 추천 점수 변화
- 테스트 사용자 삭제 이후 특징 데이터 정리

CDC는 15분 주기로 처리하므로
사용자 행동의 즉시 반영을 보증하지 않는다.

합성 사용자 데이터 기반으로
전체 피드백 루프를 검증했다.

## 9. Airflow 벡터 인덱싱 자동화

### 실행 정책

- DAG ID: cultureflow_bronze_silver
- Schedule: 매일 06:00 KST
- Max Active Runs: 1
- Max Active Tasks: 1
- Vector Task Retries: 2
- Vector Runner Timeout: 600 seconds
- Bearer Token 인증
- Job Allowlist 적용
- Docker Socket 미노출

### DAG 실행 구조

```mermaid
flowchart TD
    A[initialize_batch]
    B[collect_seoul_events]
    C[upload_bronze]
    D[bronze_to_silver]
    E[silver_to_gold]
    F[build_gold_statistics]
    G[sync_gold_vectors]
    H[validate_pipeline]

    A --> B --> C --> D --> E --> F --> G --> H
```

### 실제 Task 실행 결과

| Task ID | 실행 결과 |
| --- | --- |
| silver_to_gold | success |
| initialize_batch | success |
| bronze_to_silver | success |
| collect_seoul_events | success |
| build_gold_statistics | success |
| validate_pipeline | success |
| upload_bronze | success |
| sync_gold_vectors | success |

### 실행 증적

- Pipeline Run ID: manual__2026-11-29T16:59:40.874967+00:00
- Gold Run ID: 20261129T165940874967Z
- DAG 관측 시간: 303.799초
- 전체 E2E 검증 시간: 323.116초

Gold 갱신 이후 동일한 Gold Run ID를 대상으로
Qdrant 증분 동기화를 수행한다.

Vector Runner 실패 시 최종 DAG 성공을 차단한다.

이번 증적은 실제 수동 DAG Run의 성공 결과다.
06시 정기 실행 성공 여부는 별도 확인 대상으로 남긴다.

## 10. 통합 테스트 및 실측 성과

| 검증 항목 | 실측 결과 |
| --- | --- |
| RAG 회귀 테스트 파일 | 8/8 |
| RAG 회귀 실행 시간 | 84.821초 |
| 사용자 서비스 회귀 테스트 파일 | 13/13 |
| 사용자 서비스 회귀 실행 시간 | 60.458초 |
| Runner Replay 테스트 | 11/11 |
| 최종 DAG E2E 테스트 | 12/12 |
| Silver 행사 데이터 | 19738 |
| Gold 추천 행사 | 232 |
| Qdrant Point 수 | 232 |
| Gold-Qdrant 전수 정합성 | PASS |
| Hybrid Search | PASS |

회귀 테스트 파일 수와 개별 테스트 케이스 수는
서로 다른 집계 단위이므로 합산하지 않는다.

### 벡터 자동화 단계별 검증

| TASK | 상태 | 증적 |
| --- | --- | --- |
| 047-01 | PASS | vector_automation_preflight.txt |
| 047-02 | PASS | vector_container_runtime_test.txt |
| 047-03 | PASS | vector_runner_test.txt |
| 047-04 | PASS | vector_dag_integration_test.txt |
| 047-05 | PASS | vector_runner_replay_test.txt |
| 047-06 | PASS | vector_dag_e2e_test.txt |

## 11. 기술적 의사결정

### ADR-001. Hybrid Search

Trino의 정형 필터를 선행 적용하여
가격과 기간 등 명시적 조건을 통제한다.

### ADR-002. 증분 벡터 인덱싱

전체 재임베딩 대신 변경 유형에 따라
벡터 생성, Payload 갱신, 삭제를 분리한다.

### ADR-003. 로컬 LLM

외부 유료 API 의존도를 줄이기 위해
Ollama 기반 모델을 사용한다.

### ADR-004. 구조화된 AI 출력

LLM 출력의 자유도를 제한하고
검증 가능한 추천 이유 및 Citation을 사용한다.

### ADR-005. Runner 기반 작업 실행

Airflow와 실제 작업 실행 환경을 분리하고
HTTP 기반 Allowlist Runner를 사용한다.

### ADR-006. CDC 기반 사용자 특징 관리

서비스 트랜잭션과 분석용 특징 생성을 분리하고
CDC 및 Gold 마트로 개인화 데이터를 제공한다.

### ADR-007. 멱등성과 복구

공유 파일 잠금, 원천 Fingerprint, 결정적 Point ID를
이용해 반복 실행 및 부분 실패 이후 복구를 지원한다.

## 12. 한계 및 개선 계획

| 현재 한계 | 개선 방향 |
| --- | --- |
| 단일 호스트 Docker 환경 | 분산 인프라 검토 |
| 공유 파일 기반 잠금 | 분산 Lock 또는 Lease |
| Iceberg-Qdrant 독립 커밋 | 버전 기반 서비스 전환 |
| Runner 영속 작업 이력 부족 | 실행 상태 저장 |
| Runner 로그 기반 검증 | 구조화된 결과 계약 |
| CDC 15분 주기 | 지연시간 모니터링 |
| 합성 사용자 기반 검증 | 추천 평가 데이터 구축 |
| LLM 소형 모델 | 품질 및 속도 평가 |
| 단일 머신 자원 제한 | 부하 테스트 |
| 인증 보안 기본 구현 | TLS 및 권한 관리 |
| Streamlit 중심 UI | 배포 단계 UI 개선 |
| 채팅 저장 중심 구현 | 다중 턴 RAG |
| 정기 실행 증적 미확보 | 예약 DAG 실행 검증 |

Gold 원천 데이터가 비어 있는 경우
현재 동기화 로직은 오류를 발생시킨다.

정상적인 빈 추천 집합을 처리하는 정책은
향후 별도로 설계해야 한다.

분산 트랜잭션 및 Exactly-once 실행을
구현했다고 주장하지 않는다.

추천 품질 향상률, 운영 가용성 및 비용 절감률은
실측 자료가 확보되기 전까지 주장하지 않는다.

## 13. 검증 증적 목록

| 구분 | 리포트 |
| --- | --- |
| preflight | ../profiling/service_e2e_preflight_report.json |
| rag_regression | ../profiling/rag_full_regression_report.json |
| user_regression | ../profiling/user_service_full_regression_report.json |
| service_e2e | ../profiling/service_e2e_final_report.json |
| personalization | ../profiling/personalization_feedback_report.json |
| feedback | ../profiling/feedback_loop_final_report.json |
| vector_replay | ../profiling/vector_runner_replay_report.json |
| vector_dag | ../profiling/vector_dag_e2e_report.json |
| rag_e2e | ../profiling/rag_e2e_report.json |

## 14. 결론

CultureFlow STEP 5에서는 데이터 검색, 개인화 추천,
AI 응답 검증 및 사용자 서비스 기능을 구축했다.

기존 배치 파이프라인과 CDC 파이프라인을 연결하고
Gold 데이터 변경이 벡터 인덱스와 추천 결과에
반영되는 전체 실행 경로를 검증했다.

개발 환경에서 기능 및 정합성 검증을 완료했으며,
운영 환경 배포와 성능 검증은 후속 단계에서 수행한다.
