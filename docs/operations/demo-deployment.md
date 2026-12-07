# CultureLink 외부 HTTPS 시연

## 구성

`cultureflow-demo`는 기존 검색 인프라의 Trino, Qdrant, Ollama를 사용한다. 로그인과 채팅 저장에는 새 MySQL 서비스와 전용 볼륨을 사용한다. 기존 운영 컨테이너의 기동이나 볼륨 변경 없이 연결한다. 시연 DB에는 호스트 포트가 없고 UI는 루프백에만 바인딩한다. 기존 추천 특징과 시연 사용자 ID의 충돌을 피하기 위해 시연 계정의 시작 ID를 별도로 지정하며 행동 추적을 끈다.

`data/demo/.env`에 서로 다른 `DEMO_MYSQL_PASSWORD`와 `DEMO_MYSQL_ROOT_PASSWORD`를 설정하고 파일 권한을 600으로 제한한다. 시연 사용자 계정에는 합성 사용자 정보를 사용한다.

```bash
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml config --quiet
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml up -d --wait
curl -fsS http://127.0.0.1:18502/_stcore/health
```

Cloudflare Quick Tunnel은 루프백 시연 UI만 연결한다. 기본 게스트 시연에서는 실제 가입 경로를 숨긴다. 일반 계정을 공개하는 환경에서는 운영 승인을 받은 뒤 별도 계정 DB에 연결한다. 이메일 PIN 제한이 필요한 경우에는 Quick Tunnel 허용 목록으로 초대 대상을 지정한다. 터널 프로세스를 다시 시작하면 URL이 바뀔 수 있다. 공유 URL과 허용 이메일은 로컬 운영 기록에 보관한다.

외부 접근을 중지할 때는 시연 터널 컨테이너만 중지한다. 이전 애플리케이션 이미지로 복구할 때는 시연 Compose의 UI 이미지만 교체하고 헬스체크와 인증 차단을 다시 확인한다. 시연 DB 볼륨은 보존한다.

## CI/CD 설계

- PR에서 네트워크가 필요 없는 테스트, Compose 정적 검증, 공개 파일의 시크릿 검사를 실행한다. 라이브 백엔드 테스트는 전용 시연 호스트에서 별도로 실행한다.
- `main`의 검증된 커밋으로 CultureLink 이미지를 빌드해 커밋 SHA로 식별한다.
- 배포는 승인된 GitHub Actions 환경에서 실행하고, 배포 계정에는 시연 프로젝트에 필요한 권한만 부여한다. 운영 Docker가 있는 호스트에서 외부 PR 코드를 실행하지 않는다.
- 시연 UI만 새 이미지로 교체한 뒤 로컬 헬스체크와 HTTPS 접근 제한을 검사한다. 실패 시 직전 이미지로 돌아가고 시연 DB 볼륨을 유지한다.

CI/CD 워크플로 연결은 후속 작업이다.

## 공유 링크 미리보기

`data/demo/.env`의 `CULTURELINK_SHARE_ORIGIN`에는 현재 공개 HTTPS 주소를 끝의 슬래시 없이 설정한다. 시연 UI 이미지 빌드에서 HTML의 Open Graph 제목·설명·이미지를 설정한다. 터널 주소가 바뀌면 이 값을 갱신하고 시연 UI만 다시 빌드한 다음 공개 URL의 HTML과 배너를 확인한다.

## 무료 공유 페이지와 데모 로그인

GitHub Pages의 `gh-pages`에는 공유 HTML, 공개 배너, 탭 아이콘과 `.nojekyll`만 게시한다. 원본 HTML은 `docs/operations/share-page/index.html`이다. 메신저는 초기 HTML의 배너와 제목 메타데이터를 읽고, 브라우저는 공개 시연으로 자동 이동한다. 터널 주소를 변경하면 원본의 `__CULTURELINK_DEMO_URL__`을 모두 새 URL로 치환한 HTML을 `gh-pages`에 다시 게시한다.

시연 Compose 기본값은 데모 로그인이다. 실제 가입이 승인된 공개 시연의 로컬 설정에서는 두 인증 모드 플래그를 끈다. 데모 사용자는 이메일과 비밀번호 입력 없이 현재 Streamlit 세션에서 체험하고, 데모 채팅과 즐겨찾기는 세션에만 저장한다. 기본 서비스 인증은 기존 계정 검증 경로를 사용한다.

## 공개 공유 도메인

공유 주소는 `culturelink.kro.kr`이다. DNS CNAME은 `asb7435.github.io`를 가리키고, GitHub Pages는 `gh-pages` 루트를 게시한다. 공유 HTML은 새 도메인을 미리보기 주소와 이미지 주소로 사용한다. 공개 앱을 여는 대상은 시연 서비스의 현재 HTTPS 주소다.

2026-12-07 기존 터널 만료 후 승인받아 새 터널을 발급하고 Pages 이동 대상을 갱신했다. 공유 도메인은 HTTP 이동이 정상이지만 HTTPS 인증서 `bad_authz` 오류가 남아 있다. 새 앱 HTTPS·WebSocket과 실제 검색·계정 기능은 복구했다. [현재 결과와 재부팅 복구 절차](reboot-recovery.md)를 따른다.
