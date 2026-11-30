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

- Silver 행사 데이터 19,738건 관리.
- Gold 추천 행사 232건과
  Qdrant 벡터 232개 연계.
- 정형 검색 조건과 벡터 의미 검색 결합.
- Gold와 Qdrant 전수 정합성 검증.

## 2. 증분 벡터 인덱싱 및 멱등성

- 변경 유형별 INSERT, VECTOR_UPDATE,
  PAYLOAD_UPDATE, DELETE, SKIP 설계.
- 기존 254개 Point 중
  추천 대상에서 제외된 22개 삭제.
- 유지 대상 232개 벡터 보존.
- Payload 232건 갱신.
- 기존 벡터 변경 0건.
- 동일 배치 재실행 시 데이터 변경 0건.
- 부분 커밋 장애 이후 재동기화 검증.

## 3. Airflow 기반 파이프라인 자동화

- API 수집부터 Qdrant 동기화까지
  8개 Task 기반 DAG 구성.
- Gold Run ID 기반 배치 버전 검증.
- HTTP Runner 기반 실행 환경 분리.
- 전체 DAG 8개 Task 성공.
- DAG 완료 관측 시간 303.799초.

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
  실제 배치에서 232개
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
