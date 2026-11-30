import sys
import secrets

from pathlib import Path
from uuid import uuid4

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

from chat_repository import (
    ChatRepository,
    ChatError
)


APP = ROOT / "src/rag/streamlit_app.py"

RESPONSE = {
    "status": "EMPTY",
    "answer": "합성 테스트 추천 결과입니다.",
    "sources": [],
    "validated_reasons": [],
    "retrieval_mode": "EMPTY",
    "personalization_mode": "EMPTY"
}


def verify(app):

    assert not app.exception, [
        str(error)
        for error in app.exception
    ]


def create_app():

    app = AppTest.from_file(
        str(APP),
        default_timeout=180
    ).run()

    verify(app)

    return app


def login(app, email, password):

    app.button(
        key="login_page"
    ).click().run()

    verify(app)

    app.text_input(
        key="login_email"
    ).set_value(email)

    app.text_input(
        key="login_password"
    ).set_value(password)

    app.button(
        key="FormSubmitter:culturelink_login-로그인"
    ).click().run()

    verify(app)

    assert app.session_state.auth_user


def logout(app):

    app.button(
        key="logout_button"
    ).click().run()

    verify(app)

    assert app.session_state.auth_user is None


def select_chat(
    app,
    user_id,
    conversation_id
):

    app.selectbox(
        key=f"manage_chat_{user_id}"
    ).select(conversation_id).run()

    verify(app)


def rename(
    app,
    user_id,
    conversation_id,
    title
):

    scope = f"{user_id}_{conversation_id}"

    app.text_input(
        key=f"rename_title_{scope}"
    ).set_value(title)

    app.button(
        key=(
            f"FormSubmitter:"
            f"rename_chat_{scope}-이름 변경"
        )
    ).click().run()

    verify(app)


def delete(
    app,
    user_id,
    conversation_id,
    confirmed
):

    scope = f"{user_id}_{conversation_id}"

    app.checkbox(
        key=f"confirm_delete_{scope}"
    ).set_value(confirmed)

    app.button(
        key=(
            f"FormSubmitter:"
            f"delete_chat_{scope}-채팅 삭제"
        )
    ).click().run()

    verify(app)


def cleanup(accounts):

    with transaction() as connection:

        with connection.cursor() as cursor:

            for account in accounts:

                cursor.execute(
                    """
                    DELETE FROM auth_login_attempts
                    WHERE email_key = %s
                    """,
                    (
                        email_key(account["email"]),
                    )
                )

                cursor.execute(
                    """
                    DELETE FROM users
                    WHERE user_id = %s
                      AND user_name = %s
                    """,
                    (
                        account["user_id"],
                        account["user_name"]
                    )
                )


def expect_not_found(function):

    try:

        function()

    except ChatError as error:

        assert str(error) == (
            "CONVERSATION_NOT_FOUND"
        )

        return

    raise AssertionError(
        "EXPECTED_ACCESS_DENIAL"
    )


def main():

    service = SecureAuthService()

    repository = ChatRepository()

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(12)

    accounts = []

    try:

        for suffix in ("A", "B"):

            account = service.register(
                f"MANAGE_{suffix}_{token}",
                f"{token}-{suffix.lower()}"
                "@example.invalid",
                password
            )

            accounts.append(account)

        account_a, account_b = accounts

        user_a = account_a["user_id"]

        user_b = account_b["user_id"]

        first = repository.save_turn(
            user_a,
            "서울 전시 추천",
            RESPONSE
        )

        second = repository.save_turn(
            user_a,
            "주말 공연 추천",
            RESPONSE
        )

        third = repository.save_turn(
            user_b,
            "다른 사용자 채팅",
            RESPONSE
        )

        first_id = first["conversation_id"]

        second_id = second["conversation_id"]

        third_id = third["conversation_id"]

        app = create_app()

        # TC01: 게스트 관리 기능 차단

        assert not any(
            widget.key
            and widget.key.startswith("manage_chat_")
            for widget in app.selectbox
        )

        print("[PASS] TC01 Guest management disabled")

        # TC02: 로그인 사용자 본인 채팅만 표시

        login(
            app,
            account_a["email"],
            password
        )

        assert {
            int(row["id"])
            for row in app.session_state.archives
        } == {first_id, second_id}

        assert not any(
            row["id"] == str(third_id)
            for row in app.session_state.archives
        )

        print("[PASS] TC02 Owned conversations only")

        # TC03: 제목 변경

        select_chat(
            app,
            user_a,
            first_id
        )

        rename(
            app,
            user_a,
            first_id,
            "서울 무료 전시 모음"
        )

        titles = {
            row["conversation_id"]: row["title"]

            for row in
            repository.list_conversations(user_a)
        }

        assert titles[first_id] == (
            "서울 무료 전시 모음"
        )

        assert app.button(
            key=f"archive_{first_id}"
        ).label == "서울 무료 전시 모음"

        print("[PASS] TC03 Rename persistence")

        # TC04: 공백 제목 차단

        select_chat(
            app,
            user_a,
            first_id
        )

        rename(
            app,
            user_a,
            first_id,
            " "
        )

        assert app.error

        titles = {
            row["conversation_id"]: row["title"]

            for row in
            repository.list_conversations(user_a)
        }

        assert titles[first_id] == (
            "서울 무료 전시 모음"
        )

        print("[PASS] TC04 Blank title rejected")

        # TC05: 삭제 확인 없이 삭제 불가

        delete(
            app,
            user_a,
            first_id,
            confirmed=False
        )

        assert app.warning

        assert len(
            repository.list_conversations(user_a)
        ) == 2

        print("[PASS] TC05 Explicit deletion confirmation")

        # TC06: 현재 채팅방 열기

        app.button(
            key=f"archive_{first_id}"
        ).click().run()

        verify(app)

        assert (
            app.session_state.conversation_id
            == first_id
        )

        assert len(
            app.session_state.messages
        ) == 2

        print("[PASS] TC06 Active conversation opened")

        # TC07: 현재 채팅방 삭제

        select_chat(
            app,
            user_a,
            first_id
        )

        delete(
            app,
            user_a,
            first_id,
            confirmed=True
        )

        assert (
            app.session_state.conversation_id
            is None
        )

        assert not app.session_state.messages

        assert {
            row["conversation_id"]

            for row in
            repository.list_conversations(user_a)

        } == {second_id}

        print("[PASS] TC07 Active chat deletion")

        # TC08: 하위 메시지 삭제 확인

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM chat_messages
                    WHERE conversation_id = %s
                    """,
                    (first_id,)
                )

                assert (
                    cursor.fetchone()["cnt"]
                    == 0
                )

        print("[PASS] TC08 Message cascade deletion")

        # TC09: 다른 계정의 채팅 유지 및
        # 직접 접근 차단

        assert len(
            repository.get_messages(
                user_b,
                third_id
            )
        ) == 2

        expect_not_found(
            lambda: repository.delete_conversation(
                user_a,
                third_id
            )
        )

        expect_not_found(
            lambda: repository.rename_conversation(
                user_a,
                third_id,
                "권한 검증"
            )
        )

        print("[PASS] TC09 Cross-account protection")

        # TC10: 계정 전환 후 관리 목록 격리

        logout(app)

        login(
            app,
            account_b["email"],
            password
        )

        assert {
            int(row["id"])
            for row in app.session_state.archives
        } == {third_id}

        assert not any(
            widget.key == f"manage_chat_{user_a}"

            for widget in app.selectbox
        )

        print("[PASS] TC10 Management session isolation")

        # TC11: 재로그인 후 삭제 결과 유지

        logout(app)

        login(
            app,
            account_a["email"],
            password
        )

        assert {
            int(row["id"])
            for row in app.session_state.archives
        } == {second_id}

        print("[PASS] TC11 Deletion persistence")

        # TC12: 마지막 채팅 삭제

        select_chat(
            app,
            user_a,
            second_id
        )

        delete(
            app,
            user_a,
            second_id,
            confirmed=True
        )

        assert not app.session_state.archives

        assert not repository.list_conversations(
            user_a
        )

        assert not any(
            widget.key == f"manage_chat_{user_a}"
            for widget in app.selectbox
        )

        print("[PASS] TC12 Empty history handling")

    finally:

        cleanup(accounts)

        print("[PASS] Synthetic accounts cleanup")

    print("\n===== CHAT MANAGEMENT UI SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("RENAME_PERSISTENCE: PASS")
    print("DELETE_CONFIRMATION: PASS")
    print("CASCADE_DELETE: PASS")
    print("ACTIVE_CHAT_RESET: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("EMPTY_HISTORY: PASS")

    print("[SUCCESS] Chat management UI")


if __name__ == "__main__":

    main()
