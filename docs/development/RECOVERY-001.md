# RECOVERY-001 기존 외부 시연 서비스 복구

- 작업일: 2026-12-07 KST. GitHub 기기 인증 대기로 여러 대화에 걸쳐 진행했다. 작업 소요시간을 장애 지속시간으로 해석하지 않는다.
- 목적: 기존 Docker 환경과 데이터를 보존하면서 외부 접속과 추천·계정 기능을 복구한다.
- 상태: 새 터널 HTTPS와 서비스 기능 복구. 공유 도메인 HTTP 이동 갱신. 공유 도메인 HTTPS는 GitHub 인증서 오류로 미복구.

## 문제와 원인

18501·18502 UI와 시연 MySQL은 실행 중이었지만 MinIO·Iceberg Catalog·Trino·Spark는 종료 코드 255로 중지돼 있었다. OOM 표시는 없었고 네 컨테이너의 재시작 정책은 `no`였다. 호스트 기동 시각과 컨테이너 상태를 확인했다. 자동 재기동 정책 부재는 확인했지만 최초 종료의 정확한 OS 원인은 미확인이다.

Cloudflare 프로세스는 실행 중이었으나 기존 공유 URL과 로그에 남은 최근 임시 주소가 DNS에서 사라져 있었다. Pages HTML도 옛 주소를 가리켰다. 별도로 공유 도메인의 CNAME은 GitHub를 가리키지만 HTTPS 인증서의 호스트명이 일치하지 않았다.

## 선택과 복구

전체 재구축 대신 기존 네 컨테이너를 시작했다. 같은 볼륨과 카탈로그로 검색을 복구했다. `docker update --restart unless-stopped`를 적용하고 Compose 네 서비스에도 동일 정책을 기록했다. 이미 기동 중인 서비스 전체를 재시작하지 않았다.

공개 범위 변경 승인 요청 후 기존 터널의 재시작 명령 승인을 받아 새 임시 주소를 발급했다. 기존 시연 UI만 연결했고 내부 백엔드 공개 포트는 추가하지 않았다. 로컬 공개 주소·미리보기·비밀번호 재설정 주소를 갱신하고 시연 UI만 재빌드했다. `gh-pages`의 이동 주소를 갱신한 커밋은 `9980870`이며, 도메인 재등록 과정에서 GitHub가 생성한 게시 커밋은 `34aa85e`다.

GitHub Pages 동일 도메인을 해제 후 즉시 재등록해 인증서 재발급을 시도했다. Pages 빌드는 성공했지만 인증서 API는 `bad_authz`를 반환했다. 직접 TLS 검증도 호스트명 불일치로 실패했다. CNAME·CAA 검사에서 DNS 구성 문제는 확인되지 않았다. CA의 구체적인 거부 사유는 미확인으로 남긴다. 인증서 검증을 끄는 우회는 적용하지 않았다.

재부팅으로 사라진 임시 GitHub CLI·인증 경로를 Git 제외 영구 로컬 디렉터리로 옮겨 공식 CLI를 준비하고 기기 인증을 완료했다. 자격증명 파일은 접근 권한을 제한했다. 실제 토큰·인증 코드는 공개 문서와 Git에 포함하지 않았다.

## 실제 검증 결과

| 범위 | 결과 | 로컬 증적 |
| --- | --- | --- |
| 기존 백엔드 기동 | 기존 네 컨테이너 기동 성공 | `RECOVERY-001-m40e17bz/` |
| 재시작 정책 | 네 서비스의 런타임·Compose `unless-stopped` 일치 | `RECOVERY-001-6ogopeg3/`, `RECOVERY-001/inventory-after.json` |
| 인증 UI | 합성 계정 가입·로그인·세션·로그아웃 등 12/12 통과 및 계정 정리 | `RECOVERY-001-n13eeo1v/` |
| 저장·추천 기능 | Gold 232건·고유 키 232개. RAG `SUCCESS`, 출처 3건. Qdrant 232개·green 확인 | `RECOVERY-001-luo8rmaa/`, `RECOVERY-001/qdrant-final.json` |
| 시연 UI 배포 | 시연 UI만 재빌드·헬스 통과 | `RECOVERY-001-sij8upj0/` |
| 외부 연결 | 앱 HTTPS·HTML·JavaScript 200, WebSocket 101. 로컬 두 UI 200 | `RECOVERY-001-3v9q6cdk/` |
| 데이터 보존 | 시연 DB·운영 UI·MinIO·카탈로그·Trino·Spark의 컨테이너 ID와 마운트 구성 동일 | `RECOVERY-001/inventory-before.json`, `RECOVERY-001/verification.json` |
| 공개 범위 | 확인 대상 DB는 호스트 포트 없음, UI와 핵심 백엔드 포트는 루프백 바인딩 유지 | `RECOVERY-001/verification.json` |
| 공유 주소 | HTTP 200과 새 이동 대상 확인. HTTPS 인증서 불일치, API `bad_authz` | `RECOVERY-001/verification.json`, `RECOVERY-001/pages-final.json` |

원본 경로의 기준은 Git 제외 `docs/profiling/development/`다. 명령별 `report.json`에는 실제 실행 시각·종료 코드·소요시간이 저장된다. 초기 점검 로그와 터널 로그도 원본을 로컬에 보존했다. 합성 계정 테스트 외에 기존 사용자 데이터를 출력하거나 수정하지 않았다.

## 제한과 후속

현재 접속 가능한 HTTPS는 새 Quick Tunnel 주소이며 로컬 운영 파일에서 관리한다. 임시 주소는 다음 재시작 때 다시 바뀔 수 있다. 공유 도메인 HTTPS는 GitHub 발급 오류 해결이 필요하다. 전체 카탈로그의 행 단위 체크섬 검증, 실제 호스트 재부팅, 다른 단말·네트워크에서의 브라우저 시연과 부하 검증은 수행하지 않았다. UI 검증은 Streamlit AppTest이며 외부 연결 검증은 HTTPS와 WebSocket 클라이언트로 수행했다.

Gold의 데이터 기준일은 2026-11-30으로 확인됐다. 이번 복구에서는 재수집·재적재·RAG 재구현을 하지 않았다. 처리량·응답시간 개선율·자원 사용량은 측정하지 않았다. 고정 Named Tunnel과 호스트 부팅 설정·감시 방안은 [운영 절차](../operations/reboot-recovery.md)에 정리했다. 실제 메일 발송의 SMTP 미설정 제한도 그대로 남아 있다.

## 관련 변경

`docker-compose.yml`의 재시작 정책, 복구 운영 문서·의사결정 기록·장애 기록과 포트폴리오 증적을 갱신한다. 관련 main 커밋은 이 문서를 포함한 Git 이력에서 확인한다. 코드 변경 검증은 Compose 정적 확인과 실제 정책 일치로 수행했다.

실제 재시작 정책 변경 커밋: `ed812e218994874d766aaec359c5df25e342519f`. 문서·포트폴리오 갱신 커밋은 후속 Git 이력에서 확인한다.
