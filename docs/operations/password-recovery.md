# 비밀번호 재설정 메일

로그인 화면의 `비밀번호를 잊으셨나요?`에서 가입 이메일을 입력한다. 계정이 존재하는 경우 재설정 링크를 메일로 보내며, 화면 응답은 계정 존재 여부를 드러내지 않는다. 링크는 30분 동안 유효하고 한 번만 사용할 수 있다. 재요청은 이메일별 60초 간격으로 제한한다. DB에는 원본 토큰 대신 SHA-256 해시만 저장한다. 비밀번호는 기존 Argon2id 해시로 교체하고 로그인 실패 잠금 기록을 지운다.

## SMTP 설정

시연 앱의 무시 대상 `data/demo/.env`에 다음 변수를 설정한다. 실제 비밀번호나 SMTP 자격증명은 저장소에 기록하지 않는다.

```dotenv
CULTURELINK_PUBLIC_URL=https://your-running-app.example
CULTURELINK_SMTP_HOST=
CULTURELINK_SMTP_PORT=587
CULTURELINK_SMTP_USERNAME=
CULTURELINK_SMTP_PASSWORD=
CULTURELINK_SMTP_FROM=
CULTURELINK_SMTP_SSL=0
```

`CULTURELINK_SMTP_SSL=0`은 STARTTLS를, `1`은 SMTP SSL 연결을 사용한다. `CULTURELINK_PUBLIC_URL`은 현재 실행 중인 앱의 HTTPS 주소로 바꾼다. 공유 페이지의 자동 이동은 재설정 쿼리를 전달하지 않으므로 현재 공유 도메인을 재설정 링크 주소로 사용하지 않는다. 터널 주소가 바뀌면 이 값도 갱신한다. 메일 전송은 앱에서 구성한 SMTP 발신 계정으로 수행한다. 설정을 바꾼 뒤 시연 UI 컨테이너를 재생성해야 한다.

## DB 적용

기존 시연 DB에는 아래 DDL을 한 번 적용해야 한다. 기존 운영 DB와 데이터 볼륨은 건드리지 않는다.

```bash
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml exec -T demo-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql -ucultureflow_app cultureflow_app' < sql/ddl/mysql/005_create_auth_password_resets.sql
```

DB 포트는 컨테이너 네트워크 내부에만 둔다. 2026-12-01 KST 시연 DB에 DDL을 적용하고 UI를 배포했다. 실제 DB에서 합성 계정의 비밀번호 변경·로그인, 발급 제한·만료·재사용 거부와 계정 정리를 검증했다. 메일 전송은 모의 처리했으며 실제 SMTP 발송·수신은 아직 미확인이다. SMTP 설정이 없으면 화면에 설정 대기 안내를 표시한다.

공개 앱의 데스크톱 1280px와 모바일 390px에서 메일 요청 화면, 설정 대기 안내, 재설정 링크 진입·쿼리 제거와 미지 토큰 거부를 확인했다. 서비스·UI 테스트는 빈 이메일 거부를 포함해 8개 통과했다.

아래 통합 검증은 격리 시연 DB만 허용하고 테스트 계정만 생성·정리한다. SMTP 전송은 모의 처리하므로 실메일은 보내지 않는다.

```bash
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml exec -T demo-ui python - < tests/test_password_reset_integration.py
```
