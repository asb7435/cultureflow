# DOCS-001 STEP 1~6 증적 관리 체계

작업일은 2026-11-30 KST다. 기반 구현 커밋은 `09f12d1`이다.

## 목적과 구현

개발 타임라인과 정량 성과를 기술 면접과 포트폴리오에서 확인할 수 있도록 아키텍처, 코드, 실행 보고서와 연결했다. 원본 전체를 공개하는 방식과 검증 요약을 공개하는 방식을 비교해 접근 범위를 분리했다. 장애 기록은 기존 `docs/incidents/`를 사용한다. 공개 문서에는 환경에 종속되지 않는 집계와 경로를 남긴다. [결정 기록](../decisions/evidence-retention.md)

`docs/portfolio/`에 타임라인, 증적 인덱스, 기술 성과 등 9개 문서를 작성했다. `docs/development/`에 양식과 완료 기준을 추가했다. `scripts/docs/capture_evidence.py`는 기존 원본과 충돌하지 않는 로컬 실행 디렉터리에 로그와 JSON을 저장한다. README에서 새 문서로 이동할 수 있다.

## 검증과 결과

- Compose 정적 구성 검증 종료 코드 0. 로그와 JSON 저장을 확인했다. 로컬 원본은 `docs/profiling/development/DOCS-001-7a1hnc29/`에 있다.
- 의도적으로 종료 코드 7을 반환한 프로세스에서 실패 로그, JSON 상태와 종료 코드 보존을 확인했다. 로컬 원본은 `docs/profiling/development/DOCS-001-cxwjt339/`에 있다.
- 포트폴리오 파일 수, 상대 링크 대상, 인덱스의 원본 파일 존재 여부, Git 제외 규칙과 공개 문서의 민감정보 패턴을 검사했다.
- 성능 전후 비교와 자원 측정은 이번 문서 작업의 검증 범위 밖이다. 기존 기능 회귀 테스트는 재실행하지 않았다.

## 남은 확인

STEP 1·2의 날짜와 당시 STEP 배정은 미확인이다. 외부 HTTPS 배포, CI/CD 및 인증 브라우저 시연 기록은 후속 작업에서 추가한다. [전체 타임라인](../portfolio/development_timeline.md)
