import sys
import time
import secrets
from datetime import date

from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

from mysql_client import transaction

from secure_auth_service import (
    SecureAuthService,
    email_key
)

from session_auth import IDLE_TIMEOUT_SECONDS


APP = ROOT / "src/rag/streamlit_app.py"


def verify(app):

    assert not app.exception, [
        str(item) for item in app.exception
    ]


def form_submit(app, label):

    form_ids = {
        "로그인": "culturelink_login",
        "회원가입": "culturelink_signup"
    }

    form_id = form_ids[label]

    expected_key = (
        f"FormSubmitter:{form_id}-{label}"
    )

    matches = [
        button for button in app.button
        if button.key == expected_key
    ]

    assert len(matches) == 1, {
        "expected_key": expected_key,
        "available_buttons": [
            (button.label, button.key)
            for button in app.button
        ]
    }

    matches[0].click().run()

    verify(app)


def open_login(app):

    app.button(
        key="login_page"
    ).click().run()

    verify(app)

    assert app.session_state.page == "login"


def login(app, email, password):

    app.text_input(
        key="login_email"
    ).set_value(email)

    app.text_input(
        key="login_password"
    ).set_value(password)

    form_submit(app, "로그인")


def cleanup(email, name):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                DELETE FROM auth_login_attempts
                WHERE email_key = %s
                """,
                (email_key(email),)
            )

            cursor.execute(
                """
                DELETE u
                FROM users u
                INNER JOIN auth_accounts a
                    ON u.user_id = a.user_id
                LEFT JOIN auth_account_profiles p
                    ON p.user_id = a.user_id
                WHERE a.email = %s
                  AND COALESCE(p.full_name, u.user_name) = %s
                """,
                (email, name)
            )


def main():

    token = uuid4().hex[:12]

    name = "UI_TEST_" + token

    email = token + "@example.invalid"

    password = secrets.token_urlsafe(12)

    service = SecureAuthService()

    try:

        app = AppTest.from_file(
            str(APP),
            default_timeout=180
        ).run()

        verify(app)

        assert app.session_state.auth_user is None

        print("[PASS] TC01 Guest session")

        open_login(app)

        print("[PASS] TC02 Login navigation")

        app.button(key="auth_home").click().run()
        verify(app)
        app.button(key="signup_page").click().run()
        verify(app)
        assert app.session_state.page == "login"
        assert app.session_state.auth_mode == "signup"
        app.button(key="show_login").click().run()
        verify(app)

        app.button(
            key="show_signup"
        ).click().run()

        verify(app)

        assert (
            app.session_state.auth_mode
            == "signup"
        )

        print("[PASS] TC03 Signup navigation")

        for birth_date in ("2000-02-30", "2000-02-29"):
            app.text_input(key="signup_name").set_value(name)
            app.text_input(key="signup_birth_date").set_value(birth_date)
            app.text_input(key="signup_email").set_value(email)
            app.text_input(key="signup_password").set_value(password)
            app.text_input(key="signup_confirmation").set_value(password)
            form_submit(app, "회원가입")
            if birth_date == "2000-02-30":
                assert app.session_state.auth_mode == "signup"
                assert "생년월일" in app.error[0].value

        assert (
            app.session_state.auth_mode
            == "login"
        )

        assert app.text_input(key="login_email").value == email

        print("[PASS] TC04 Actual registration")

        login(
            app,
            email,
            "incorrect-password"
        )

        assert app.session_state.auth_user is None

        assert app.error
        assert app.text_input(key="login_email").value == email
        assert app.text_input(key="login_password").value == ""

        print("[PASS] TC05 Invalid login")

        login(app, email, password)

        user = app.session_state.auth_user

        assert user["user_name"] == name

        assert app.session_state.page == "chat"

        assert "password" not in user

        assert "password_hash" not in user

        user_id = user["user_id"]

        assert "birth_date" not in user
        with transaction() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT p.full_name, p.birth_date, u.user_name
                    FROM auth_account_profiles p
                    JOIN users u ON u.user_id = p.user_id
                    WHERE p.user_id = %s
                    """,
                    (user_id,),
                )
                assert cursor.fetchone() == {
                    "full_name": name,
                    "birth_date": date(2000, 2, 29),
                    "user_name": "컬처링크 회원",
                }

        print("[PASS] TC06 Authenticated session")

        app.run()

        verify(app)

        assert (
            app.session_state.auth_user["user_id"]
            == user_id
        )

        print("[PASS] TC07 Session persistence")

        # 실제 인증 ID가 RAG에 전달되는지
        # 검색 엔진을 모킹하여 확인한다.

        fixture = {
            "status": "EMPTY",
            "answer": "테스트 검색 결과 없음",
            "sources": [],
            "validated_reasons": []
        }

        with patch(
            "rag_chain.RagChain.answer",
            return_value=fixture
        ) as answer:

            app.button(
                key="quick_전시·미술"
            ).click().run()

            verify(app)

            assert answer.call_count == 1

            assert (
                answer.call_args.kwargs["user_id"]
                == user_id
            )

        print("[PASS] TC08 Verified RAG user ID")

        # 로그아웃 시 사용자 데이터 초기화

        app.session_state.saved_events = {
            "TEST_EVENT": {}
        }

        app.session_state.archives = [
            {
                "id": "test",
                "title": "테스트",
                "messages": []
            }
        ]

        app.button(
            key="logout_button"
        ).click().run()

        verify(app)

        assert app.session_state.auth_user is None

        assert not app.session_state.messages

        assert not app.session_state.archives

        assert not app.session_state.saved_events

        print("[PASS] TC09 Logout isolation")

        # 세션 유휴 시간 만료

        open_login(app)

        login(app, email, password)

        assert app.session_state.auth_user

        app.session_state.auth_last_activity = (
            time.monotonic()
            - IDLE_TIMEOUT_SECONDS
            - 1
        )

        app.run()

        verify(app)

        assert app.session_state.auth_user is None

        print("[PASS] TC10 Session expiration")

        # 비활성화된 계정의 기존 세션 차단

        open_login(app)

        login(app, email, password)

        assert app.session_state.auth_user

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    UPDATE users
                    SET is_active = FALSE
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

        app.run()

        verify(app)

        assert app.session_state.auth_user is None

        print("[PASS] TC11 Revoked account session")

        # 독립 브라우저 세션 간 인증 상태 분리

        second = AppTest.from_file(
            str(APP),
            default_timeout=180
        ).run()

        verify(second)

        assert second.session_state.auth_user is None

        assert not second.session_state.messages

        print("[PASS] TC12 Independent session")

    finally:

        cleanup(email, name)

        print("[PASS] Synthetic account cleanup")

    print("\n===== AUTH UI SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("REGISTRATION_UI: PASS")
    print("LOGIN_UI: PASS")
    print("AUTHENTICATED_RAG_ROUTING: PASS")
    print("LOGOUT_ISOLATION: PASS")
    print("SESSION_EXPIRATION: PASS")
    print("ACCOUNT_REVOCATION: PASS")

    print("[SUCCESS] Authentication UI validation")


if __name__ == "__main__":

    main()
