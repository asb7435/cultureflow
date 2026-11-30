# 비밀번호 재설정 메일

로그인 화면의 `비밀번호를 잊으셨나요?`에서 가입 이메일을 입력한다. 계정이 존재하는 경우 재설정 링크를 메일로 보내며, 화면 응답은 계정 존재 여부를 드러내지 않는다. 링크는 30분 동안 유효하고 한 번만 사용할 수 있다. 재요청은 이메일별 60초 간격으로 제한한다. DB에는 원본 토큰 대신 SHA-256 해시만 저장한다. 비밀번호는 기존 Argon2id 해시로 교체하고 로그인 실패 잠금 기록을 지운다.

## SMTP 설정

시연 앱의 무시 대상 `data/demo/.env`에 다음 변수를 설정한다. 실제 비밀번호나 SMTP 자격증명은 저장소에 기록하지 않는다.

```dotenv
CULTURELINK_PUBLIC_URL=https://culturelink.kro.kr
CULTURELINK_SMTP_HOST=
CULTURELINK_SMTP_PORT=587
CULTURELINK_SMTP_USERNAME=
CULTURELINK_SMTP_PASSWORD=
CULTURELINK_SMTP_FROM=
CULTURELINK_SMTP_SSL=0
```

`CULTURELINK_SMTP_SSL=0`은 STARTTLS를, `1`은 SMTP SSL 연결을 사용한다. `CULTURELINK_PUBLIC_URL`은 실제 앱으로 연결되는 HTTPS 주소여야 한다. 메일 전송은 앱에서 구성한 SMTP 발신 계정으로 수행한다. 설정을 바꾼 뒤 시연 UI 컨테이너를 재생성해야 한다.

## DB 적용

기존 시연 DB에는 아래 DDL을 한 번 적용해야 한다. 기존 운영 DB와 데이터 볼륨은 건드리지 않는다.

```bash
docker compose --env-file data/demo/.env -f docs/operations/demo.compose.yml exec -T demo-mysql sh -c 'exec mysql -ucultureflow_app -p"$MYSQL_PASSWORD" cultureflow_app' < sql/ddl/mysql/005_create_auth_password_resets.sql
```

DB 포트는 컨테이너 네트워크 내부에만 둔다. 실제 이메일 전달, 만료 링크와 재사용 차단을 확인한 뒤 메일 서비스 작동으로 표시한다. 현재 코드 테스트는 SMTP와 DB 경계를 모의 처리했으므로 실제 메일 발송은 확인되지 않았다.
