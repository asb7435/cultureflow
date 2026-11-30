# CultureFlow

CultureFlow는 서울 문화행사 데이터를 수집하고 검색·추천을 제공하는 데이터 레이크하우스 프로젝트입니다. CultureLink는 행사 탐색, 질의응답, 즐겨찾기와 채팅 기록을 제공하는 Streamlit UI입니다.

## 아키텍처

- 서울 문화행사 API에서 수집한 데이터를 MinIO와 Iceberg에 적재합니다. Spark는 Bronze 원본을 Silver로 정제하고 Gold 추천·통계 데이터를 생성합니다.
- MySQL의 사용자 행동 변경은 Debezium과 Kafka를 거쳐 레이크하우스에 반영됩니다. Airflow가 배치, CDC 처리 및 벡터 증분 동기화를 조율합니다.
- CultureLink는 Trino의 구조화 검색과 Qdrant의 벡터 검색을 결합하고 Ollama로 답변을 생성합니다. 응답 스키마와 인용을 검증하고 실패하면 템플릿으로 응답합니다.

[배치 오케스트레이션](docs/architecture/step3_batch_orchestration.md) · [CDC 파이프라인](docs/architecture/step4_cdc_pipeline.md) · [RAG 서비스](docs/architecture/step5_rag_service.md)

## 로컬 실행

Docker Engine, Docker Compose, Bash, Python 3이 필요합니다. 현재 Ollama Compose 설정은 NVIDIA CDI GPU를 요청합니다. GPU가 없는 호스트에는 별도의 CPU용 Compose 구성이 필요합니다. 운영 중인 프로젝트와 컨테이너 이름이 겹치므로 신규 설치는 별도 호스트에서 실행합니다.

### 환경변수

신규 설치에서 프로젝트 루트에 `.env`를 생성합니다. 생성기는 기존 파일이 있으면 중단합니다.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install cryptography
python scripts/setup/generate_secret_template.py --output .env
chmod 600 .env
```

| 변수 | 설정 |
| --- | --- |
| `SEOUL_API_KEY`, `SEOUL_API_BASE_URL` | 사용할 서울 문화행사 API의 키와 주소 |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | 생성기가 발급하는 오브젝트 스토리지 자격증명 |
| `AIRFLOW_DB_*`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_API_SECRET`, `AIRFLOW_JWT_SECRET` | Airflow DB 설정, 암호화 키와 서비스 시크릿 |
| `CDC_MYSQL_ROOT_PASSWORD`, `CDC_MYSQL_APP_PASSWORD`, `CDC_MYSQL_DEBEZIUM_PASSWORD` | 각각 관리자, 앱, CDC 커넥터에 쓰이는 MySQL 비밀번호 |
| `CULTUREFLOW_TRINO_*`, `CULTUREFLOW_QDRANT_URL`, `CULTUREFLOW_OLLAMA_URL`, `CULTURELINK_MYSQL_*` | 클라이언트 접속 설정. Compose 내부 앱의 주소는 서비스 정의에서 관리합니다. |
| `CULTURELINK_ACTIVITY_TRACKING` | 사용자 행동 추적 설정. 시연에서는 기본값 `0`을 사용하거나 합성 계정으로만 활성화합니다. |

전체 변수는 [.env.example](.env.example)을 참고합니다.

### 구성 확인 및 시작

```bash
bash scripts/cultureflow.sh validate
bash scripts/cultureflow.sh services
```

빈 전용 호스트에서 외부 카탈로그 볼륨을 만든 뒤 Compose 스택을 시작합니다. 같은 이름의 볼륨이나 스택이 이미 있는 호스트는 기존 배포 절차를 따릅니다.

```bash
docker volume create cultureflow_iceberg_catalog_data
docker compose -f docker-compose.yml up -d
compose_files=()
for file in docker-compose.yml docker-compose.{airflow,runner,ingestion,cdc,rag,auth,vector,culturelink}.yml; do
  compose_files+=(-f "$file")
done
docker compose --project-name cultureflow "${compose_files[@]}" up -d
bash scripts/cultureflow.sh status
```

신규 스택에서 전체 시연 데이터를 준비하려면 MinIO의 `warehouse` 버킷, MySQL과 레이크하우스 스키마, Debezium 커넥터, Gold 적재 및 Qdrant 인덱싱이 필요합니다. 스키마는 `sql/ddl/`, CDC 초기화는 `scripts/setup/create_cdc_user.py`와 `scripts/setup/register_mysql_connector.py`, 파이프라인과 인덱싱은 아키텍처 문서를 참고합니다. Ollama에는 코드에서 요구하는 `qwen2.5:1.5b`와 `bge-m3:latest` 모델이 필요하며, 실행 시 모델 다이제스트를 확인합니다. 사용자 관련 데이터는 합성 계정과 합성 활동으로 준비합니다.

- CultureLink UI · `http://127.0.0.1:18501`
- CultureLink 상태 · `http://127.0.0.1:18501/_stcore/health`
- Airflow UI · `http://127.0.0.1:18081`

## 기존 검증 기록

개발 환경에서 RAG 회귀 테스트 파일 8/8, 사용자 서비스 회귀 테스트 파일 13/13, 최종 벡터 DAG E2E 테스트 12/12를 기록했습니다. Gold 추천 행사 232건과 Qdrant 포인트 232개의 정합성 및 동일 배치 재실행도 검증했습니다. DAG 결과는 수동 실행 기록입니다. [RAG 통합 테스트 기록](docs/architecture/step5_rag_service.md#10-통합-테스트-및-실측-성과)

## 개발 이력과 포트폴리오

STEP 1~6의 개발 이력과 검증 범위, 실제 측정값과 문제 해결 사례는 [포트폴리오 문서](docs/portfolio/project_overview.md)에 정리했습니다. 새 작업의 기록 방법은 [개발 일지 관리](docs/development/README.md)를 참고하세요.
