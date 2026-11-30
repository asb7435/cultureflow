# DEPLOY-002 공개 링크 시연

2026-11-30 KST에 사용자 승인으로 CultureLink 시연을 링크 기반 공개 접근으로 전환했다. 이메일 PIN을 제거하면 방문자가 계정을 만들 수 있으므로 공개 시연에서는 로그인과 가입 경로를 비활성화했다. 별도 시연 이미지에만 게스트 설정을 적용하고 기존 서비스에서는 기본 인증 동작을 유지했다.

Streamlit AppTest에서 게스트 설정과 기본 설정의 로그인 버튼 동작을 비교했다. 공개 HTTPS의 페이지·헬스체크 요청과 Streamlit WebSocket 업그레이드가 성공했다. 기존 서비스 헬스체크와 시연 DB의 호스트 포트 비공개를 확인했다. 공개 브라우저에서의 전체 검색 흐름과 동시 접속 부하는 미검증이다.

원본은 로컬 `docs/profiling/development/`의 `DEPLOY-002-81glslj3/`(AppTest), `DEPLOY-002-5jb00nw7/`(시연 이미지 빌드), `DEPLOY-002-5nyk0bml/`(공개 연결)에 있다. 공유 URL은 로컬 `data/demo/public-tunnel-url`에 보관한다.
