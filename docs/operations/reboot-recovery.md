# 기존 서비스 및 재부팅 후 복구

## 2026-12-07 확인 상태

기존 운영 UI는 18501, 공개 시연 UI는 18502의 루프백 포트에 연결한다. 현재 시연 HTTPS 주소는 Git 제외 파일 `data/demo/public-tunnel-url`에서 읽는다. 새 주소를 GitHub Pages의 `gh-pages` 이동 대상으로 게시했다. `http://culturelink.kro.kr/`의 HTML은 새 대상으로 이동하지만, `https://culturelink.kro.kr/`은 GitHub 인증서 `bad_authz`로 복구되지 않았다. 인증서 검증을 끄거나 HTTP에서 계정 정보를 입력하는 방식으로 우회하지 않는다.

## 복구 순서

Docker가 실제로 구동되는 호스트에서 다음 순서를 사용한다. 초기화 서비스와 다른 실습 프로젝트의 컨테이너를 한꺼번에 시작하지 않는다.

```bash
docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Ports}}'
docker start cultureflow-minio cultureflow-iceberg-rest cultureflow-trino cultureflow-spark
curl --fail http://127.0.0.1:19000/minio/health/ready
curl --fail http://127.0.0.1:18181/v1/config
curl --fail http://127.0.0.1:18080/v1/info
curl --fail http://127.0.0.1:18501/_stcore/health
curl --fail http://127.0.0.1:18502/_stcore/health
```

의존 서비스가 준비되기 전에는 잠시 기다렸다가 확인한다. 필요할 경우 확인된 시연 DB·UI의 기존 컨테이너만 `docker start`한다. 데이터 볼륨 삭제, Compose `down -v`, DB 초기화와 파이프라인 재적재는 이 절차에 포함하지 않는다.

MinIO·Iceberg Catalog·Trino·Spark에는 Compose와 실제 컨테이너에 `restart: unless-stopped`를 적용했다. UI·시연 DB·터널에도 기존 동일 정책이 있다. Docker 데몬이 다시 시작되면 정책이 적용되지만, 운영자가 명시적으로 중지한 컨테이너는 수동 기동이 필요할 수 있다. 실제 호스트 재부팅 검증은 하지 않았다.

## Quick Tunnel 주소 갱신

Cloudflare Quick Tunnel의 주소는 프로세스 수명에 한정된다. 컨테이너의 실행 상태만으로 이전 URL의 유효성을 판단하지 않는다. 자동 재시작 후에는 주소가 바뀌거나 이전 연결이 사라질 수 있으므로 외부 DNS·HTTPS·WebSocket을 따로 검사한다.

1. 기존 공개 설정 변경 승인을 확인한 후 터널만 재시작한다.
2. `docker logs --tail 100 cultureflow-demo-public-tunnel`에서 새 URL을 확인한다. 원본 로그는 로컬에만 보관한다.
3. 새 주소의 `/_stcore/health`가 신뢰된 HTTPS에서 200인지 확인하고 로컬 `data/demo/public-tunnel-url`에 기록한다.
4. 로컬 `data/demo/.env`의 `CULTURELINK_PUBLIC_URL`, `CULTURELINK_SHARE_ORIGIN`을 새 주소로 갱신한다. 비밀번호 재설정에는 쿼리를 제거하는 공유 페이지 대신 앱 주소를 사용한다.
5. 시연 UI만 반영한다. 기존 시연 DB와 운영 UI는 재생성하지 않는다.

```bash
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml up -d --build --no-deps --wait --wait-timeout 120 demo-ui
```

6. `docs/operations/share-page/index.html`의 `__CULTURELINK_DEMO_URL__`을 새 주소로 치환해 `gh-pages/index.html`만 갱신한다. 기존 CNAME·배너·아이콘을 보존한다.
7. 공개 HTML·JavaScript 200, Streamlit WebSocket 101과 실제 검색·합성 계정 인증을 확인한다. UI 헬스 200만으로 RAG가 복구됐다고 판단하지 않는다.

## GitHub Pages HTTPS

DNS CNAME은 `asb7435.github.io`를 가리킨다. Pages 사용자 지정 도메인은 `culturelink.kro.kr`, 게시 경로는 `gh-pages`의 `/`다. 이번에 동일 도메인을 해제 후 즉시 재등록했지만 GitHub API의 인증서 상태는 `bad_authz`였다. CAA는 Let's Encrypt 발급을 허용했다. 구체적인 CA 거부 사유와 발급 제한 여부는 확인되지 않았다.

Git 제외 인증 디렉터리를 사용하는 다음 명령으로 재확인한다.

```bash
GH_CONFIG_DIR="$PWD/data/github-auth" data/tools/github-cli/gh api repos/asb7435/cultureflow/pages --jq '{cname,status,https_certificate,https_enforced}'
```

인증서가 발급된 뒤 정상 TLS 응답을 확인하고 `https_enforced=true`로 설정한다. 반복적인 도메인 삭제·재등록은 피한다. 상태가 계속 `bad_authz`라면 실제 DNS·API 결과를 첨부해 GitHub 지원에 확인을 요청한다. 지원 요청은 이번 복구에서 전송하지 않았다.

## 재부팅 안정화 검토

- **적용:** 네 핵심 컨테이너의 재시작 정책과 Compose 일치. 기존 컨테이너·볼륨 보존. GitHub 도구와 인증 파일은 재부팅 때 지워지는 임시 디렉터리 대신 Git 제외 `data/tools/`, `data/github-auth/`에 보관하고 인증 파일 권한을 제한했다.
- **호스트 작업:** Docker 데몬의 부팅 시 시작을 실제 호스트에서 확인한다. Docker Desktop/WSL이면 Windows 로그인·Docker Desktop·해당 WSL 배포판의 시작 조건을 확인한다. 이 실행 환경은 호스트 systemd를 관리하는 환경이 아니므로 자동 시작 설정을 설치하지 않았다.
- **권장 후속:** Cloudflare 계정에 관리되는 고정 Named Tunnel과 사용 권한이 있는 DNS 도메인을 연결하면 재시작 후에도 공개 호스트명을 유지할 수 있다. `culturelink.kro.kr`의 네임서버 위임 가능 여부를 먼저 확인한다. 새 도메인 구매·유료 요금제·새 공개 설정은 별도 승인 후 진행한다. Tunnel 토큰은 로컬 비밀 파일 또는 시크릿 저장소에 보관한다.
- **대안:** Quick Tunnel을 유지하면서 시작 후 주소 변경을 감지하고 Pages 이동 대상을 갱신하는 자동화도 가능하다. GitHub 쓰기 인증을 호스트에 두어야 하고 주소 변경·DNS 전파를 해결하지 못하므로 이번에는 설치하지 않았다.
- **관측:** Docker 상태, 내부 준비 상태, 외부 HTTPS·WebSocket, 공유 도메인 인증서 만료를 분리해 감시한다. 호스트가 꺼져 있으면 로컬 터널만으로 서비스 가용성을 보장할 수 없다.

[Cloudflare Quick Tunnels](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/) · [GitHub Pages HTTPS 문제 해결](https://docs.github.com/en/pages/configuring-a-custom-domain-for-your-github-pages-site/troubleshooting-custom-domains-and-github-pages) · [복구 일지](../development/RECOVERY-001.md)
