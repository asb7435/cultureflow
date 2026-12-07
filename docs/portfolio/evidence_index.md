# 성과별 증적 인덱스

원본 열의 파일명은 로컬 `docs/profiling/`을 기준으로 한다. 원본, 백업, 런타임 출력은 로컬 Git 제외 경로에 보존한다. 코드와 테스트는 검증 방법의 근거로, 실행 결과는 보고서와 아키텍처 기록으로 인용한다.

| ID | 검증 범위 | 코드·공개 문서 | 로컬 원본 |
| --- | --- | --- | --- |
| E01 | 서울 API 수집, 프로파일링, Bronze 적재·재처리 | [수집 코드](../../src/ingestion/), [복구 테스트](../../tests/test_collection_recovery.py) | `collection_v2_report.txt`, `seoul_initial_profile.txt`, `bronze_v2_idempotency_report.txt` |
| E02 | 표준화·품질 격리·Silver MERGE·Gold 마트 | [품질 코드](../../src/quality/), [변환 코드](../../src/transformation/), [SQL](../../sql/ddl/) | `standardization_v2_report.txt`, `quarantine_v2_report.txt`, `silver_merge_test_report.txt`, `gold_recommendation_report.txt` |
| E03 | 배치 재시도, 재실행 및 단일 실행 시간 | [배치 설계](../architecture/step3_batch_orchestration.md), [배치 DAG](../../airflow/dags/cultureflow_bronze_silver.py) | `day3_final_validation.txt`, `silver_v3_success_report.txt`, `silver_v3_stale_batch_report.txt` |
| E04 | CDC 재실행, 체크포인트 복구와 MySQL–Silver–Gold 정합성 | [CDC 설계](../architecture/step4_cdc_pipeline.md), [스트리밍 코드](../../src/streaming/), [CDC DAG](../../airflow/dags/cultureflow_cdc_pipeline.py) | `cdc_commit_recovery_test_v2.txt`, `mysql_silver_reconciliation.txt`, `gold_cdc_reconciliation.txt`, `airflow_cdc_scheduled_test.txt` |
| E05 | 증분 벡터 인덱싱, 재실행, RAG 및 사용자 기능 | [RAG 설계](../architecture/step5_rag_service.md), [증분 동기화](../../src/rag/sync_gold_events.py) | `day5_completion_report.json`, `vector_runner_replay_report.json`, `vector_dag_e2e_report.json`, `rag_full_regression_report.json`, `user_service_full_regression_report.json` |
| E06 | 합성 행동 기반 개인화와 응답 검증 | [랭커](../../src/rag/personalized_ranker.py), [응답 검증기](../../src/rag/response_validator.py) | `feedback_loop_final_report.json`, `personalization_feedback_report.json`, `response_validator_test.txt` |
| E07 | Iceberg 카탈로그 백업, 격리 복원, 볼륨 마이그레이션 | [백업 코드](../../scripts/backup/), [마이그레이션 코드](../../scripts/maintenance/), [Compose](../../docker-compose.yml) | `catalog_persistence_inventory.json`, `catalog_backup_report.json`, `catalog_restore_report.json`, `catalog_migration_final_report.json`. 백업 실물은 로컬 `data/backups/catalog/` |
| E08 | 로컬 포트 정책, 민감정보 검사 및 자원 관측 | [운영 코드](../../scripts/monitoring/), [자원 정책](../../config/monitoring/resource_policy.json) | `network_security_v2_report.json`, `secret_exposure_v2_report.json`, `resource_profile_report.json`, `operations_v2_final_report.json` |
| E09 | CultureLink 컨테이너와 RAG·시간 조건 검증 | [서비스 Compose](../../docker-compose.culturelink.yml), [날짜 해석](../../src/rag/temporal_parser.py) | `culturelink_deployment_resume_report.json`, `container_rag_e2e_report.json`, `temporal_v2_deployment_report.json` |
| E10 | 컨테이너 인증·채팅·즐겨찾기·행동과 운영 통합 | [인증 E2E](../../tests/test_container_auth_e2e.py), [피드백 E2E](../../tests/test_container_feedback_e2e.py) | `container_auth_e2e_report.json`, `container_chat_favorite_e2e_report.json`, `container_feedback_e2e_report.json`, `container_e2e_final_report.json`, `task052_completion_report.json` |
| E11 | UI v2 로컬 배포와 체크 범위 | [UI 코드](../../src/rag/ui/), [배포 코드](../../scripts/deployment/deploy_ui_v2.py) | `ui_final_v2_report.json`, `ui_v2_deployment_report.json` |
| E12 | 최초 GitHub 게시 | Git 커밋 `09f12d1095cd2b12e7ea74cb24206a5096640c64` | 원격 `refs/heads/main`과 로컬 HEAD 대조 기록 |
| E13 | 회귀 재검증 11개 파일과 한국어 날짜 기대값 갱신 | [회귀 일지](../development/REG-001.md) | `development/REG-001-en3ab79r/`, `development/REG-001-no_siavq/` |
| E14 | 격리 시연 DB, HTTPS 비인증 차단과 운영 UI 헬스 | [배포 일지](../development/DEPLOY-001.md), [시연 구성](../operations/demo-deployment.md) | `development/DEPLOY-001-mmxijfo6/`, `development/DEPLOY-001-l3id10xn/` |
| E15 | 게스트 전용 공개 HTTPS 및 Streamlit 연결 | [공개 전환 일지](../development/DEPLOY-002.md) | `development/DEPLOY-002-81glslj3/`, `development/DEPLOY-002-5nyk0bml/` |
| E16 | 공개 링크 초기 HTML 미리보기, 배너 전달 및 헬스 | [공유 배너 일지](../development/DEPLOY-003.md) | `development/DEPLOY-003-icvf97la/`, `development/DEPLOY-003-vxvd69a0/` |
| E17 | 세션별 데모 로그인과 GitHub Pages 소개 | [작업 일지](../development/DEPLOY-004.md) | `development/DEPLOY-004-sed9mlbk/`, `development/DEPLOY-004-lxslsbjz/` |
| E18 | 일반 회원가입, 로그인 잠금 및 세션 회귀 | [인증 작업 일지](../development/AUTH-001.md) | `development/AUTH-001-9nbbd9jh/` |
| E19 | 추천 비요청 안내와 기존 검색 경로 회귀 | [RAG 작업 일지](../development/RAG-001.md) | `development/RAG-001-rkctbfgq/` |
| E20 | 홈 카드 순환과 컬처링크 탭 아이콘 | [UI 작업 일지](../development/UI-001.md) | `development/UI-001-f_qinlk_/`, `development/UI-001-0r3i5kd5/` |
| E21 | 일반 회원가입 입력 검증과 인증 프로필 분리 | [가입 개선 일지](../development/AUTH-002.md) | `development/AUTH-002-2ixm4uq4/`, `development/AUTH-002-psz08x0w/` |
| E22 | 공개 회원가입, 비밀번호 정책 및 브라우저 로그인 | [공개 가입 일지](../development/AUTH-003.md) | `development/AUTH-003-t77lrz_z/`, `development/AUTH-003-fyeo03j5/` |
| E23 | 모바일 로그인 실패 후 재입력 | [로그인 일지](../development/AUTH-004.md) | `development/AUTH-004-1e3gv46x/` |
| E24 | 홈 추천 버튼·프롬프트 순서와 제작자 표기 | [홈 UI 일지](../development/UI-005.md) | `development/UI-005-0zjo09ee/` |
| E25 | 비밀번호 재설정 토큰 보안·발급 제한·해시 변경 경로 | [재설정 코드](../../src/rag/secure_auth_service.py), [회귀 테스트](../../tests/test_password_reset_service.py), [작업 일지](../development/AUTH-006.md) | `development/AUTH-006-*/` (SMTP/DB 경계 모의 테스트) |
| E26 | 시연 DB 마이그레이션·UI 배포 및 실제 DB 재설정·만료·재사용 검증 | [통합 테스트](../../tests/test_password_reset_integration.py), [운영 안내](../operations/password-recovery.md) | `development/AUTH-006-99_rsi0d/`, `development/AUTH-006-enfjxprl/`, `development/AUTH-006-2o9x5aqp/` (실제 DB, SMTP만 모의 처리) |
| E27 | 제출 콜백 보완·빈 이메일 거부·공개 모바일/데스크톱 재설정 화면 검증 | [후속 일지](../development/AUTH-006.md), [입력 회귀 테스트](../../tests/test_password_reset_service.py) | `development/AUTH-006-3k0kip_s/` (8/8), `development/AUTH-006-pq3ibr9k/` (실제 DB 7개 항목), `development/AUTH-006-mohi96i8/` (1280px·390px), `development/AUTH-006-oihlt_ci/` (최종 빌드) |
| E28 | 기존 백엔드·데이터 볼륨 보존 복구, 계정·추천 기능 검증 | [복구 일지](../development/RECOVERY-001.md), [재시작 정책](../../docker-compose.yml) | `development/RECOVERY-001/` (복구 전후 인벤토리), `development/RECOVERY-001-m40e17bz/`, `development/RECOVERY-001-n13eeo1v/` (12/12), `development/RECOVERY-001-luo8rmaa/` (Gold 232건·RAG 출처 3건) |
| E29 | 새 외부 HTTPS·WebSocket·공유 페이지 갱신 및 HTTPS 미복구 원인 | [운영 절차](../operations/reboot-recovery.md), [장애 사례](../incidents/RECOVERY-001.md) | `development/RECOVERY-001-3v9q6cdk/`, `development/RECOVERY-001/pages-final.json`; 공유 도메인 HTTPS는 `bad_authz` |
