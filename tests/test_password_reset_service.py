import hashlib
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from urllib.parse import parse_qs, urlparse
import unittest

import sys
from pathlib import Path
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src/rag"))

import secure_auth_service
from auth_service import AuthError, verify_password
from secure_auth_service import SecureAuthService


class FakeCursor:
    def __init__(self, rows):
        self.rows = iter(rows)
        self.queries = []

    def execute(self, query, params=None):
        self.queries.append((query, params))

    def fetchone(self):
        return next(self.rows)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class FakeConnection:
    def __init__(self, cursor):
        self.fake_cursor = cursor

    def cursor(self):
        return self.fake_cursor


class FakeSMTP:
    message = None
    fail_delivery = False

    def __init__(self, *_args, **_kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def starttls(self, **_kwargs):
        pass

    def login(self, *_args):
        pass

    def send_message(self, message):
        if FakeSMTP.fail_delivery:
            raise OSError("simulated SMTP outage")
        self.message = message
        FakeSMTP.message = message


class PasswordResetServiceTests(unittest.TestCase):
    def setUp(self):
        import os

        self.env = {
            "CULTURELINK_SMTP_HOST": "smtp.example.test",
            "CULTURELINK_SMTP_PORT": "587",
            "CULTURELINK_SMTP_USERNAME": "sender@example.test",
            "CULTURELINK_SMTP_PASSWORD": "unit-test-secret",
            "CULTURELINK_SMTP_FROM": "sender@example.test",
            "CULTURELINK_PUBLIC_URL": "https://culturelink.example.test",
        }
        self.old_env = {key: os.environ.get(key) for key in self.env}
        os.environ.update(self.env)
        FakeSMTP.fail_delivery = False
        self.smtp = secure_auth_service.smtplib.SMTP
        self.old_transaction = secure_auth_service.transaction
        secure_auth_service.smtplib.SMTP = FakeSMTP

    def tearDown(self):
        import os
        for key, value in self.old_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        secure_auth_service.smtplib.SMTP = self.smtp
        secure_auth_service.transaction = self.old_transaction
        FakeSMTP.fail_delivery = False

    def test_email_contains_single_use_token_and_only_hash_is_stored(self):
        cursor = FakeCursor([{"user_id": 42}, None])
        self.cursor = cursor
        secure_auth_service.transaction = self.transaction
        FakeSMTP.message = None

        SecureAuthService().request_password_reset("member@example.test")

        self.assertIsInstance(FakeSMTP.message, EmailMessage)
        self.assertEqual(FakeSMTP.message["To"], "member@example.test")
        link = next(
            line for line in FakeSMTP.message.get_content().splitlines()
            if "reset_token=" in line
        )
        token = parse_qs(urlparse(link).query)["reset_token"][0]
        stored_hash = cursor.queries[4][1][2]
        self.assertEqual(stored_hash, hashlib.sha256(token.encode()).hexdigest())
        self.assertNotIn(token, stored_hash)
        self.assertIn("30분", FakeSMTP.message.get_content())

    def transaction(self):
        cursor = self.cursor

        @contextmanager
        def context():
            yield FakeConnection(cursor)
        return context()

    def test_repeat_request_is_throttled(self):
        now = datetime.now(timezone.utc)
        cursor = FakeCursor([
            {"user_id": 42},
            {"requested_at": now - timedelta(seconds=5), "now_utc": now},
        ])
        self.cursor = cursor
        secure_auth_service.transaction = self.transaction
        FakeSMTP.message = None

        SecureAuthService().request_password_reset("member@example.test")

        self.assertEqual(len(cursor.queries), 4)
        self.assertIsNone(FakeSMTP.message)

    def test_mail_failure_invalidates_token_without_exposing_account_status(self):
        cursor = FakeCursor([{"user_id": 42, "email": "member@example.test"}, None])
        self.cursor = cursor
        secure_auth_service.transaction = self.transaction
        FakeSMTP.fail_delivery = True

        with self.assertLogs(secure_auth_service.LOGGER, level="WARNING") as captured:
            SecureAuthService().request_password_reset("member@example.test")

        self.assertEqual(cursor.queries[-1][1][0], cursor.queries[4][1][0])
        self.assertNotIn("member@example.test", " ".join(captured.output))
        self.assertNotIn("simulated SMTP outage", " ".join(captured.output))

    def test_reset_password_updates_hash_and_consumes_token(self):
        token = "a" * 43
        cursor = FakeCursor([{"email_key": "b" * 64, "user_id": 42}])
        self.cursor = cursor
        secure_auth_service.transaction = self.transaction

        self.assertTrue(SecureAuthService().reset_password(token, "new-pass-123"))

        password_update = cursor.queries[1]
        self.assertTrue(verify_password(password_update[1][0], "new-pass-123"))
        self.assertEqual(password_update[1][1], 42)
        self.assertIn("SET used_at", cursor.queries[2][0])
        self.assertIn("DELETE FROM auth_login_attempts", cursor.queries[3][0])

    def test_unknown_token_is_rejected(self):
        cursor = FakeCursor([None])
        self.cursor = cursor
        secure_auth_service.transaction = self.transaction

        with self.assertRaisesRegex(AuthError, "INVALID_RESET_TOKEN"):
            SecureAuthService().reset_password("a" * 43, "new-pass-123")

    def test_existing_password_length_policy_is_enforced(self):
        with self.assertRaisesRegex(AuthError, "INVALID_PASSWORD"):
            SecureAuthService().reset_password("a" * 43, "short")

    def test_empty_email_request_is_rejected(self):
        with self.assertRaisesRegex(AuthError, "INVALID_EMAIL"):
            SecureAuthService().request_password_reset("")

    def test_login_screen_opens_email_reset_form(self):
        from unittest.mock import patch

        app_path = Path(__file__).resolve().parents[1] / "src/rag/streamlit_app.py"
        with patch.object(SecureAuthService, "request_password_reset") as request:
            app = AppTest.from_file(str(app_path), default_timeout=60).run()
            self.assertFalse(app.exception, [str(item) for item in app.exception])
            app.button(key="login_page").click().run()
            app.button(key="show_password_reset").click().run()
            self.assertEqual(app.session_state.auth_mode, "password_reset_request")
            app.text_input(key="password_reset_email").set_value("member@example.test")
            app.button(
                key="FormSubmitter:culturelink_password_reset_request-재설정 링크 보내기"
            ).click().run()

        request.assert_called_once_with("member@example.test")
        self.assertTrue(any("재설정 메일" in item.value for item in app.info))


if __name__ == "__main__":
    unittest.main()
