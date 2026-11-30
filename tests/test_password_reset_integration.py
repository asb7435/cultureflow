"""격리 시연 DB에서 실행한다. 메일 전송만 모의 처리하며 합성 계정은 정리한다."""

import hashlib
import json
import os
import secrets
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

from auth_service import AuthError
from mysql_client import transaction
from secure_auth_service import SecureAuthService, email_key


def main():
    assert os.getenv("CULTURELINK_MYSQL_HOST") == "demo-mysql", "격리 시연 DB에서만 실행하세요."
    service = SecureAuthService()
    marker = uuid4().hex
    email = f"reset-{marker}@example.invalid"
    missing = f"missing-{marker}@example.invalid"
    old_password = secrets.token_urlsafe(12)
    new_password = secrets.token_urlsafe(12)
    user_id = None
    sent = []
    checks = []

    class Mailbox:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def starttls(self, **kwargs):
            pass

        def login(self, *args):
            pass

        def send_message(self, message):
            sent.append(message)

    def execute(sql, args):
        with transaction() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, args)
                return cursor.fetchone() if cursor.description else None

    def rejected(call, code):
        try:
            call()
        except AuthError as error:
            assert str(error) == code
        else:
            raise AssertionError("거부해야 하는 작업이 성공했습니다.")

    try:
        account = service.register("합성 재설정 검증", email, old_password)
        user_id = account["user_id"]
        settings = {
            "CULTURELINK_SMTP_HOST": "smtp.example.invalid",
            "CULTURELINK_SMTP_PORT": "587",
            "CULTURELINK_SMTP_SSL": "0",
            "CULTURELINK_SMTP_USERNAME": "synthetic@example.invalid",
            "CULTURELINK_SMTP_PASSWORD": "synthetic-test-only",
            "CULTURELINK_SMTP_FROM": "synthetic@example.invalid",
            "CULTURELINK_PUBLIC_URL": "https://example.invalid",
        }
        with patch.dict(os.environ, settings), patch("secure_auth_service.smtplib.SMTP", Mailbox):
            service.request_password_reset(email)
            assert len(sent) == 1
            link = next(line for line in sent[-1].get_content().splitlines() if "reset_token=" in line)
            token = parse_qs(urlparse(link).query)["reset_token"][0]
            row = execute("SELECT token_hash FROM auth_password_resets WHERE user_id = %s", (user_id,))
            assert row["token_hash"] == hashlib.sha256(token.encode()).hexdigest()
            checks.append("토큰 원문 미저장")

            service.request_password_reset(email)
            assert len(sent) == 1
            checks.append("60초 재요청 차단")

            service.request_password_reset(missing)
            assert len(sent) == 1
            checks.append("미가입 계정 메일 미발송")

            rejected(lambda: service.reset_password(token, "short"), "INVALID_PASSWORD")
            service.reset_password(token, new_password)
            rejected(lambda: service.login(email, old_password), "INVALID_CREDENTIALS")
            assert service.login(email, new_password)["user_id"] == user_id
            checks.append("비밀번호 교체와 로그인")

            rejected(lambda: service.reset_password(token, old_password), "INVALID_RESET_TOKEN")
            checks.append("사용한 토큰 재사용 차단")

            execute("UPDATE auth_password_resets SET requested_at = TIMESTAMPADD(SECOND, -61, UTC_TIMESTAMP(6)) WHERE user_id = %s", (user_id,))
            service.request_password_reset(email)
            link = next(line for line in sent[-1].get_content().splitlines() if "reset_token=" in line)
            expired_token = parse_qs(urlparse(link).query)["reset_token"][0]
            execute("UPDATE auth_password_resets SET expires_at = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE user_id = %s", (user_id,))
            rejected(lambda: service.reset_password(expired_token, old_password), "INVALID_RESET_TOKEN")
            checks.append("만료 토큰 차단")
    finally:
        execute("DELETE FROM auth_password_resets WHERE email_key IN (%s, %s)", (email_key(email), email_key(missing)))
        execute("DELETE FROM auth_login_attempts WHERE email_key = %s", (email_key(email),))
        if user_id:
            execute("DELETE u FROM users u JOIN auth_accounts a ON a.user_id = u.user_id WHERE u.user_id = %s AND a.email = %s", (user_id, email))
            assert execute("SELECT user_id FROM auth_accounts WHERE user_id = %s", (user_id,)) is None
        checks.append("합성 계정 정리")
    print(json.dumps({"status": "PASS", "checks": checks, "real_email_sent": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
