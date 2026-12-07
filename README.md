# CultureFlow

CultureFlow는 서울시 문화행사 공공데이터를 기반으로 데이터 수집, 정제, 적재, 품질 검증 및 AI 추천 서비스까지 연결한 데이터 엔지니어링 개인 프로젝트입니다.

단순한 문화행사 추천 챗봇을 개발하는 것보다, 서비스에서 활용하는 데이터를 어떤 방식으로 수집하고 가공하며 일관된 품질을 유지할 수 있는지에 중점을 두고 프로젝트를 진행했습니다.

서울시 문화행사 API를 활용한 배치 데이터 수집과 MySQL, Kafka, Debezium을 활용한 CDC 기반 데이터 처리 환경을 구성했습니다. MinIO와 Apache Iceberg를 기반으로 레이크하우스 저장소를 구성하고, Bronze·Silver·Gold 계층을 분리하여 원본 데이터의 보존, 데이터 정제 및 서비스 목적에 맞는 데이터 가공을 수행했습니다.

Spark를 활용한 데이터 처리 과정에서는 날짜, 결측치, 가격 정보 등 원천 데이터에서 발생하는 품질 문제를 확인하고, 데이터 품질 검증 규칙과 오류 데이터 격리 방식을 적용했습니다. 또한 Airflow를 활용하여 데이터 처리 작업 간 의존성을 관리하고 파이프라인을 오케스트레이션하는 환경을 구성했습니다.

가공된 데이터는 Trino를 통한 구조화 데이터 조회와 Qdrant 기반 벡터 검색에 활용했으며, RAG 기반 AI 추천 챗봇과 연계하여 최종 사용자가 자연어로 문화행사 정보를 검색할 수 있도록 구성했습니다.

프로젝트를 통해 데이터 수집부터 서비스 제공까지 전체 데이터 흐름을 경험하고, 데이터 품질과 처리 과정의 재현성, 시스템 간 데이터 정합성 및 테스트의 중요성을 학습했습니다. CultureLink는 이 데이터를 사용하는 Streamlit 웹 앱으로, 행사 탐색, 자연어 질의응답, 즐겨찾기와 로그인 사용자별 채팅 기록을 제공합니다.

## 현재 기능

- 행사 검색 결과와 추천 답변에 공식 출처를 연결하고, 날짜·지역·예산 조건과 하이브리드 검색을 지원합니다.
- 홈 추천 카드와 빠른 질문, 행사 상세 탐색, 즐겨찾기, 로그인 사용자별 대화 이력을 제공합니다.
- 회원가입은 이름·생년월일·이메일·비밀번호를 입력하며 생년월일은 달력에서 선택합니다. 신규 비밀번호는 8~20자이고 DB에는 Argon2id 해시를 저장합니다.
- 로그인 실패 제한과 세션 만료를 적용합니다. 로그인 화면에는 비밀번호 재설정 메일 요청 및 일회용 링크 입력 흐름이 구현되어 있습니다. 실제 이메일 발송은 SMTP 설정이 필요하며, 설정·DB 적용 절차는 [비밀번호 재설정 운영 안내](docs/operations/password-recovery.md)를 참고하세요.
- 공개 데모는 기존 검색 인프라를 사용하고 별도 MySQL DB·볼륨에 계정 데이터를 격리합니다. 내부 DB와 백엔드 포트는 외부에 직접 공개하지 않습니다.

2026-12-07 복구한 [현재 HTTPS 시연](https://strongly-converted-liberty-roughly.trycloudflare.com/)에 접속할 수 있습니다. 임시 터널 주소는 재시작 때 바뀔 수 있습니다. 공유 도메인 [https://culturelink.kro.kr](https://culturelink.kro.kr/)의 HTTP 이동 대상은 갱신했지만 도메인 자체의 HTTPS는 GitHub 인증서 발급 오류로 미복구 상태입니다. [복구 결과와 재부팅 절차](docs/operations/reboot-recovery.md)를 참고하세요.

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
| `CULTURELINK_PUBLIC_URL`, `CULTURELINK_SMTP_*` | 비밀번호 재설정 링크 생성과 메일 발송용 주소 및 SMTP 연결 정보. 자격증명은 `.env` 계열의 로컬 무시 파일에만 설정합니다. |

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

공개 데모 스택은 기존 운영 UI와 분리해 `127.0.0.1:18502`에 바인딩합니다. 데모 DB의 초기 DDL은 `sql/ddl/mysql/`을 사용하며, 기존 볼륨에는 새 DDL이 자동으로 다시 실행되지 않으므로 마이그레이션 시 [비밀번호 재설정 운영 안내](docs/operations/password-recovery.md)를 확인하세요.

## 기존 검증 기록

개발 환경에서 RAG 회귀 테스트 파일 8/8, 사용자 서비스 회귀 테스트 파일 13/13, 최종 벡터 DAG E2E 테스트 12/12를 기록했습니다. Gold 추천 행사 232건과 Qdrant 포인트 232개의 정합성 및 동일 배치 재실행도 검증했습니다. DAG 결과는 수동 실행 기록입니다. [RAG 통합 테스트 기록](docs/architecture/step5_rag_service.md#10-통합-테스트-및-실측-성과)

## 개발 이력과 포트폴리오

STEP 1~6의 개발 이력과 검증 범위, 실제 측정값과 문제 해결 사례는 [포트폴리오 문서](docs/portfolio/project_overview.md)에 정리했습니다. 새 작업의 기록 방법은 [개발 일지 관리](docs/development/README.md)를 참고하세요.
