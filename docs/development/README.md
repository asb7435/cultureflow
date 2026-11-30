# 개발 일지 관리

주요 작업마다 [작업 일지 양식](task-template.md)으로 기록한다. [전체 타임라인](../portfolio/development_timeline.md), [ADR](../decisions/README.md), [장애 기록](../incidents/README.md), [성능 기록](../benchmarks/README.md), [운영](../operations/README.md)과 [포트폴리오](../portfolio/project_overview.md)를 함께 갱신한다.

1. 작업 ID와 요구사항을 적고 구현 범위와 검증 기준을 정한다.
2. 실제로 실행한 명령, 종료 코드, 소요 시간과 원본 경로를 남긴다. 실패와 중단 기록도 보존한다.
3. 구현 결과와 테스트 범위를 확인한다. 미실행 항목, 미확인 수치, 기준값이 없는 개선율은 각각 표시한다.
4. 기술 선택과 Trade-off는 기존 ADR에 추가하거나 새 ADR로 기록한다. 포트폴리오 성과를 코드와 실제 증적에 연결한다.
5. 공개 문서와 Git 변경을 검토하고 원본이 추적 대상에서 제외되었는지 확인한다. 의미 있는 한국어 커밋 메시지를 사용하고 관련 해시는 이후 작업 일지나 릴리스에서 연결한다.

원본은 `docs/profiling/`과 `data/backups/`에 로컬 보존한다. 공개 요약에서 API 키, 비밀번호, 토큰, 개인정보, 인증 로그, 환경 내부 경로와 시스템 식별정보를 제거한다. 명령 인자에 비밀번호를 넣거나 시크릿 값을 로그에 출력하는 방식은 피한다. 실제 사용자 관련 검증에는 합성 데이터를 사용한다.

향후 검증 실행은 아래 명령으로 로컬 JSON 보고서와 표준 출력·오류 로그를 남길 수 있다.

```bash
python3 scripts/docs/capture_evidence.py TASK-000 bash scripts/cultureflow.sh validate
```

완료 처리는 구현, 테스트 실행, 실제 결과 확인, 로그 저장, 개발 일지, ADR, 포트폴리오 근거, Git 상태의 여덟 항목을 검토한 뒤 한다.
