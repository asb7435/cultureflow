import json
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
PROFILING = ROOT / "docs/profiling"
ARCHITECTURE = ROOT / "docs/architecture"

FENCE = chr(96) * 3

REPORTS = {
    "preflight": "service_e2e_preflight_report.json",
    "rag_regression": "rag_full_regression_report.json",
    "user_regression": "user_service_full_regression_report.json",
    "service_e2e": "service_e2e_final_report.json",
    "personalization": "personalization_feedback_report.json",
    "feedback": "feedback_loop_final_report.json",
    "vector_replay": "vector_runner_replay_report.json",
    "vector_dag": "vector_dag_e2e_report.json",
    "rag_e2e": "rag_e2e_report.json"
}

LOGS = {
    "047-01": (
        "vector_automation_preflight.txt",
        "[SUCCESS] TASK-047-01 PREFLIGHT"
    ),
    "047-02": (
        "vector_container_runtime_test.txt",
        "[SUCCESS] TASK-047-02"
    ),
    "047-03": (
        "vector_runner_test.txt",
        "[SUCCESS] TASK-047-03"
    ),
    "047-04": (
        "vector_dag_integration_test.txt",
        "[SUCCESS] TASK-047-04"
    ),
    "047-05": (
        "vector_runner_replay_test.txt",
        "[SUCCESS] TASK-047-05"
    ),
    "047-06": (
        "vector_dag_e2e_test.txt",
        "[SUCCESS] TASK-047-06"
    )
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def load_reports():
    reports = {}

    for key, filename in REPORTS.items():
        path = PROFILING / filename

        require(
            path.is_file(),
            f"MISSING_REPORT: {filename}"
        )

        reports[key] = json.loads(
            path.read_text(encoding="utf-8")
        )

        print("[PASS] Evidence:", filename)

    for key in (
        "preflight",
        "rag_regression",
        "user_regression",
        "service_e2e",
        "feedback",
        "vector_replay",
        "vector_dag"
    ):
        require(
            reports[key].get("status") == "PASS",
            f"FAILED_EVIDENCE: {key}"
        )

    return reports


def validate_logs():
    results = {}

    for task_id, (filename, marker) in LOGS.items():
        path = PROFILING / filename

        require(
            path.is_file(),
            f"MISSING_LOG: {filename}"
        )

        content = path.read_text(
            encoding="utf-8",
            errors="replace"
        )

        require(
            marker in content.splitlines(),
            f"MISSING_SUCCESS_MARKER: {task_id}"
        )

        results[task_id] = {
            "status": "PASS",
            "log": filename
        }

        print("[PASS] Task evidence:", task_id)

    return results


def table(headers, rows):
    def cell(value):
        return str(value).replace(
            "|", "\\|"
        ).replace("\n", " ")

    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(
            "---" for _ in headers
        ) + " |"
    ]

    for row in rows:
        lines.append(
            "| " + " | ".join(
                cell(value) for value in row
            ) + " |"
        )

    return "\n".join(lines)


def mermaid(content):
    return (
        FENCE + "mermaid\n"
        + content.strip()
        + "\n" + FENCE
    )


def write_text(path, content):
    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    path.write_text(
        content.strip() + "\n",
        encoding="utf-8"
    )

    require(
        path.stat().st_size > 0,
        f"EMPTY_OUTPUT: {path}"
    )

    print(
        "[PASS] Generated:",
        path.relative_to(ROOT)
    )


def main():
    reports = load_reports()
    task_evidence = validate_logs()

    dag = reports["vector_dag"]
    replay = reports["vector_replay"]
    rag = reports["rag_regression"]
    user = reports["user_regression"]
    feedback = reports["personalization"]

    changes = dag["vector_changes"]
    replay_changes = replay["replay_changes"]

    require(
        dag["gold_rows"] == dag["qdrant_points"],
        "GOLD_VECTOR_COUNT_MISMATCH"
    )

    require(
        dag["failed"] == 0,
        "DAG_TEST_FAILURE"
    )

    require(
        len(dag["task_states"]) == 8,
        "INVALID_DAG_TASK_COUNT"
    )

    require(
        all(
            state == "success"
            for state in dag["task_states"].values()
        ),
        "DAG_TASK_FAILURE"
    )

    require(
        changes["before_count"]
        + changes["inserted"]
        - changes["deleted"]
        == changes["after_count"],
        "INVALID_VECTOR_COUNT_TRANSITION"
    )

    for key in (
        "inserted",
        "deleted",
        "vector_changes",
        "payload_changes"
    ):
        require(
            replay_changes[key] == 0,
            f"REPLAY_MUTATION: {key}"
        )

    require(
        replay_changes["fingerprint_match"],
        "REPLAY_FINGERPRINT_MISMATCH"
    )

    require(
        rag["failed_test_files"] == 0,
        "RAG_REGRESSION_FAILURE"
    )

    require(
        user["failed_test_files"] == 0,
        "USER_REGRESSION_FAILURE"
    )

    print("[PASS] Evidence consistency")

    checked_at = datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()

    sections = []

    def add(content):
        sections.append(content.strip())

    add(f"""
# CultureFlow STEP 5

## RAG 및 AI 추천 서비스 기술 문서

- 프로젝트명: CultureFlow
- 서비스명: 컬처링크 (Culture Link)
- 슬로건: 당신의 취향과 서울의 문화를 잇다.
- 문서 생성일: {checked_at}
- 데이터 기준일: {dag['as_of_date']}
- 검증 배치 ID: {dag['gold_run_id']}
- 구현 범위: TASK-034 ~ TASK-047

본 문서는 개발 환경의 실제 테스트 결과를 기반으로 작성했다.
실서비스 SLA 및 추천 정확도를 보증하는 문서는 아니다.
""")

    add("""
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
""")

    add("## 2. 전체 시스템 아키텍처")

    add(mermaid("""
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
"""))

    add("""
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
""")

    add("""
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
""")

    add("""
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
""")

    add("### 4.1 실제 증분 동기화 결과")

    add(table(
        ["측정 항목", "실측값"],
        [
            ["이전 Point 수", changes["before_count"]],
            ["이후 Point 수", changes["after_count"]],
            ["신규 삽입", changes["inserted"]],
            ["삭제", changes["deleted"]],
            ["벡터 변경", changes["vector_changes"]],
            ["Payload 변경", changes["payload_changes"]],
            ["기존 벡터 보존", changes["preserved_vectors"]],
            [
                "동일 Embedding Hash 벡터 보존",
                dag["unchanged_embeddings_preserved"]
            ]
        ]
    ))

    add("### 4.2 동일 배치 재실행 결과")

    add(table(
        ["측정 항목", "실측값"],
        [
            [
                "첫 실행 시간(초)",
                replay["first_execution_seconds"]
            ],
            [
                "재실행 시간(초)",
                replay["replay_execution_seconds"]
            ],
            ["재실행 INSERT", replay_changes["inserted"]],
            ["재실행 DELETE", replay_changes["deleted"]],
            [
                "재실행 벡터 변경",
                replay_changes["vector_changes"]
            ],
            [
                "재실행 Payload 변경",
                replay_changes["payload_changes"]
            ],
            ["Fingerprint 동일", "PASS"]
        ]
    ))

    add("""
변경 없는 데이터의 재임베딩을 방지하고,
Payload 갱신과 벡터 갱신을 독립적으로 처리한다.

전체 재임베딩 대비 실제 시간 단축률은
비교 벤치마크를 수행하지 않았으므로 산정하지 않는다.
""")

    add("""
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
""")

    add("### 5.3 실제 피드백 루프 검증")

    add(table(
        ["항목", "검증 결과"],
        [
            [
                "대상 행사",
                feedback.get("target_event", "미확인")
            ],
            [
                "이전 모드",
                feedback.get("before_mode", "미확인")
            ],
            [
                "이후 모드",
                feedback.get("after_mode", "미확인")
            ],
            [
                "추천 점수 변화",
                feedback.get(
                    "target_score_delta",
                    "미확인"
                )
            ],
            [
                "개인 선호도 기여",
                feedback.get(
                    "preference_contribution",
                    "미확인"
                )
            ]
        ]
    ))

    add("""
위 결과는 합성 사용자 행동 기반 기능 검증이다.
실제 사용자 CTR, 전환율 및 추천 정확도 향상을
입증하는 온라인 실험 결과는 아니다.

### 주요 모듈

- src/rag/feature_repository.py
- src/rag/personalized_ranker.py
""")

    add("""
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
""")

    add("""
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
""")

    add("## 8. CDC 기반 개인화 피드백 루프")

    add(mermaid("""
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
"""))

    add("""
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
""")

    add("""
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
""")

    add("### DAG 실행 구조")

    add(mermaid("""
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
"""))

    add("### 실제 Task 실행 결과")

    add(table(
        ["Task ID", "실행 결과"],
        [
            [name, state]
            for name, state in dag["task_states"].items()
        ]
    ))

    add(f"""
### 실행 증적

- Pipeline Run ID: {dag['pipeline_run_id']}
- Gold Run ID: {dag['gold_run_id']}
- DAG 관측 시간: {dag['dag_observation_seconds']}초
- 전체 E2E 검증 시간: {dag['duration_seconds']}초

Gold 갱신 이후 동일한 Gold Run ID를 대상으로
Qdrant 증분 동기화를 수행한다.

Vector Runner 실패 시 최종 DAG 성공을 차단한다.

이번 증적은 실제 수동 DAG Run의 성공 결과다.
06시 정기 실행 성공 여부는 별도 확인 대상으로 남긴다.
""")

    add("## 10. 통합 테스트 및 실측 성과")

    add(table(
        ["검증 항목", "실측 결과"],
        [
            [
                "RAG 회귀 테스트 파일",
                f"{rag['passed_test_files']}/{rag['executed_test_files']}"
            ],
            [
                "RAG 회귀 실행 시간",
                f"{rag['duration_seconds']}초"
            ],
            [
                "사용자 서비스 회귀 테스트 파일",
                f"{user['passed_test_files']}/{user['executed_test_files']}"
            ],
            [
                "사용자 서비스 회귀 실행 시간",
                f"{user['duration_seconds']}초"
            ],
            [
                "Runner Replay 테스트",
                f"{replay['passed']}/{replay['test_cases']}"
            ],
            [
                "최종 DAG E2E 테스트",
                f"{dag['passed']}/{dag['test_cases']}"
            ],
            ["Silver 행사 데이터", dag["silver_rows"]],
            ["Gold 추천 행사", dag["gold_rows"]],
            ["Qdrant Point 수", dag["qdrant_points"]],
            ["Gold-Qdrant 전수 정합성", "PASS"],
            ["Hybrid Search", "PASS"]
        ]
    ))

    add("""
회귀 테스트 파일 수와 개별 테스트 케이스 수는
서로 다른 집계 단위이므로 합산하지 않는다.

### 벡터 자동화 단계별 검증
""")

    add(table(
        ["TASK", "상태", "증적"],
        [
            [
                task_id,
                result["status"],
                result["log"]
            ]
            for task_id, result in task_evidence.items()
        ]
    ))

    add("""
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
""")

    add("""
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
""")

    add("## 13. 검증 증적 목록")

    add(table(
        ["구분", "리포트"],
        [
            [key, f"../profiling/{filename}"]
            for key, filename in REPORTS.items()
        ]
    ))

    add("""
## 14. 결론

CultureFlow STEP 5에서는 데이터 검색, 개인화 추천,
AI 응답 검증 및 사용자 서비스 기능을 구축했다.

기존 배치 파이프라인과 CDC 파이프라인을 연결하고
Gold 데이터 변경이 벡터 인덱스와 추천 결과에
반영되는 전체 실행 경로를 검증했다.

개발 환경에서 기능 및 정합성 검증을 완료했으며,
운영 환경 배포와 성능 검증은 후속 단계에서 수행한다.
""")

    document = "\n\n".join(sections)

    for number in range(1, 15):
        require(
            f"## {number}." in document,
            f"MISSING_SECTION: {number}"
        )

    require(
        document.count(FENCE) == 6,
        "INVALID_MERMAID_FENCES"
    )

    require(
        dag["gold_run_id"] in document,
        "MISSING_EXECUTION_EVIDENCE"
    )

    print("[PASS] Technical document structure")

    technical_path = (
        ARCHITECTURE / "step5_rag_service.md"
    )

    write_text(technical_path, document)

    portfolio = f"""
# CultureFlow - 포트폴리오 핵심 성과

## 프로젝트 소개

서울시 문화행사 데이터를 수집하고
사용자 취향 기반으로 행사를 추천하는
데이터 엔지니어링 기반 AI 서비스.

## 핵심 기술

Python, SQL, Spark, Iceberg, MinIO, Trino,
Airflow, Kafka, Debezium, MySQL,
Qdrant, LangChain, Ollama, Streamlit, Docker.

## 1. 데이터 레이크하우스 기반 추천 서비스

- Silver 행사 데이터 {dag['silver_rows']:,}건 관리.
- Gold 추천 행사 {dag['gold_rows']:,}건과
  Qdrant 벡터 {dag['qdrant_points']:,}개 연계.
- 정형 검색 조건과 벡터 의미 검색 결합.
- Gold와 Qdrant 전수 정합성 검증.

## 2. 증분 벡터 인덱싱 및 멱등성

- 변경 유형별 INSERT, VECTOR_UPDATE,
  PAYLOAD_UPDATE, DELETE, SKIP 설계.
- 기존 {changes['before_count']}개 Point 중
  추천 대상에서 제외된 {changes['deleted']}개 삭제.
- 유지 대상 {changes['preserved_vectors']}개 벡터 보존.
- Payload {changes['payload_changes']}건 갱신.
- 기존 벡터 변경 {changes['vector_changes']}건.
- 동일 배치 재실행 시 데이터 변경 0건.
- 부분 커밋 장애 이후 재동기화 검증.

## 3. Airflow 기반 파이프라인 자동화

- API 수집부터 Qdrant 동기화까지
  8개 Task 기반 DAG 구성.
- Gold Run ID 기반 배치 버전 검증.
- HTTP Runner 기반 실행 환경 분리.
- 전체 DAG 8개 Task 성공.
- DAG 완료 관측 시간 {dag['dag_observation_seconds']}초.

## 4. CDC 기반 개인화 피드백 루프

- MySQL, Debezium, Kafka, Spark CDC 연계.
- Change History 및 Current State 관리.
- 지역 및 카테고리 선호도 마트 구축.
- 행동 기반 추천 점수 재정렬.
- 합성 사용자 기반 피드백 루프 검증.

## 5. RAG 출력 검증 및 사용자 서비스

- LangChain과 Ollama 기반 추천 응답.
- Citation 및 구조화된 JSON 출력 검증.
- 검증 실패 시 결정적 템플릿 적용.
- 인증, 채팅 저장, 즐겨찾기 구현.
- RAG 및 사용자 서비스 회귀 테스트 통과.

## 이력서용 프로젝트 기술 문구

- Spark, Iceberg, Trino 기반 Medallion Architecture를
  구성하고 문화행사 데이터 처리 파이프라인 구현.

- Trino 정형 필터와 Qdrant 벡터 검색을 결합한
  Hybrid Search 및 행동 기반 개인화 추천 구현.

- Hash 기반 변경 감지와 증분 벡터 동기화를 적용하여
  실제 배치에서 {changes['preserved_vectors']}개
  기존 벡터 재사용 및 Gold-Qdrant 전수 정합성 검증.

- Airflow 8개 Task 기반 데이터 수집, 가공,
  벡터 인덱싱 자동화 및 반복 실행 멱등성 검증.

- MySQL-Debezium-Kafka-Spark CDC를 연계하여
  사용자 행동 기반 분석 마트 및
  개인화 피드백 루프 구현.

## 성과 표기 주의 사항

- 개발 환경에서 측정한 결과임을 명시한다.
- 추천 정확도 향상률이나 CTR은 주장하지 않는다.
- 동시 사용자 처리량은 부하 테스트 이후 산정한다.
- 재임베딩 절감 건수와 시간 절감률을 구분한다.
- 정기 실행 성공은 별도 증적 확보 후 표기한다.
"""

    portfolio_path = (
        ARCHITECTURE / "step5_portfolio_summary.md"
    )

    write_text(portfolio_path, portfolio)

    completion = {
        "task": "TASK-048",
        "status": "PASS",
        "step": 5,
        "project": "CultureFlow",
        "service": "Culture Link",
        "implementation_range": "TASK-034 ~ TASK-047",
        "completion_basis": (
            "Historical development test evidence"
        ),
        "gold_run_id": dag["gold_run_id"],
        "as_of_date": dag["as_of_date"],
        "silver_rows": dag["silver_rows"],
        "gold_rows": dag["gold_rows"],
        "qdrant_points": dag["qdrant_points"],
        "dag_task_count": len(dag["task_states"]),
        "vector_changes": changes,
        "replay_changes": replay_changes,
        "vector_automation_evidence": task_evidence,
        "reports": REPORTS,
        "documents": [
            {
                "path": str(
                    technical_path.relative_to(ROOT)
                ),
                "lines": len(
                    document.splitlines()
                )
            },
            {
                "path": str(
                    portfolio_path.relative_to(ROOT)
                ),
                "lines": len(
                    portfolio.strip().splitlines()
                )
            }
        ],
        "limitations": [
            "Historical development-environment evidence",
            "Scheduled batch not separately verified",
            "No production SLA or load-test guarantee",
            "No measured recommendation accuracy improvement"
        ],
        "checked_at": checked_at
    }

    completion_path = (
        PROFILING / "step5_completion_report.json"
    )

    write_text(
        completion_path,
        json.dumps(
            completion,
            ensure_ascii=False,
            indent=2,
            default=str
        )
    )

    saved = json.loads(
        completion_path.read_text(
            encoding="utf-8"
        )
    )

    require(
        saved["status"] == "PASS",
        "INVALID_COMPLETION_REPORT"
    )

    print("[PASS] Completion report validation")

    print("\n===== STEP 5 COMPLETION SUMMARY =====")
    print("DOCUMENT_SECTIONS: 14")
    print("EVIDENCE_REPORTS:", len(reports))
    print("VECTOR_TASK_EVIDENCE:", len(task_evidence))
    print(
        "TECHNICAL_DOCUMENT_LINES:",
        len(document.splitlines())
    )
    print(
        "PORTFOLIO_DOCUMENT_LINES:",
        len(portfolio.strip().splitlines())
    )
    print("SILVER_ROWS:", dag["silver_rows"])
    print("GOLD_ROWS:", dag["gold_rows"])
    print("QDRANT_POINTS:", dag["qdrant_points"])
    print("AIRFLOW_TASKS:", len(dag["task_states"]))
    print("RAG_REGRESSION: PASS")
    print("USER_SERVICE_REGRESSION: PASS")
    print("CDC_FEEDBACK_LOOP: PASS")
    print("VECTOR_AUTOMATION: PASS")
    print("DOCUMENTATION: PASS")
    print("REPORT:", completion_path)
    print("[SUCCESS] STEP 5 documentation")


if __name__ == "__main__":
    main()
