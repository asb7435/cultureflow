# DEPLOY-001 CultureLink HTTPS 시연

작업일은 2026-11-30 KST다. [시연 구성과 배포 설계](../operations/demo-deployment.md)

기존 19개 서비스의 네트워크와 저장소를 유지하면서 접근 제한이 적용된 외부 시연 URL을 구성하는 작업이다. GitHub Pages는 정적 포트폴리오에 사용할 수 있지만 Streamlit과 데이터 백엔드에는 별도 런타임이 필요하다. 기존 UI를 그대로 연결하는 방안과 별도 UI·MySQL을 기동하는 방안을 검토했다. 기존 DB와 시연 쓰기를 분리하기 위해 두 번째 방안을 선택했다. 무료 임시 터널은 별도 호스팅 비용 없이 시연할 수 있고 URL 지속성은 터널 프로세스에 의존한다.

`docs/operations/demo.compose.yml`과 `demo-init.sh`로 시연 UI를 기동하고 합성 계정용 별도 테이블과 ID 범위를 초기화했다. 시연 DB에 호스트 포트를 열지 않았으며 행동 추적을 껐다. 기존 운영 UI와 시연 UI의 로컬 헬스체크가 모두 통과했다. 시연 DB의 합성 행 삽입, ID 범위 및 롤백을 검증했다. 최초 검증에서는 메타데이터 조회에 의존한 ID 확인이 실패했고 실제 삽입 결과를 검증하도록 바꿨다.

외부 HTTPS의 UI, 헬스, Streamlit WebSocket 경로에 대해 비인증 요청이 모두 이메일 인증 페이지로 리디렉션됨을 확인했다. 허용 이메일로 PIN을 완료한 브라우저 시연은 미확인이다. 외부 부하와 응답 성능은 측정하지 않았다.

검증 원본은 로컬 `docs/profiling/development/`의 `DEPLOY-001-osdv8zhc/`(기동), `DEPLOY-001-u7zvgro9/`(첫 DB 검증), `DEPLOY-001-mmxijfo6/`(DB 재검증), `DEPLOY-001-l3id10xn/`(HTTPS 차단 및 헬스)에 있다.
