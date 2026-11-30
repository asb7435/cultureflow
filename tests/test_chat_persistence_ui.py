import sys
import secrets

from uuid import uuid4
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

from mysql_client import transaction

from chat_repository import ChatRepository

from secure_auth_service import (
    SecureAuthService,
    email_key
)


APP = ROOT / "src/rag/streamlit_app.py"

RESPONSE = {
    "status": "EMPTY",
    "answer": "합성 문화행사 검색 결과입니다.",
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


def search(app):

    with patch(
        "rag_chain.RagChain.answer",
        return_value=RESPONSE.copy()
    ):

        app.button(
            key="quick_전시·미술"
        ).click().run()

        verify(app)


def append_question(app, question):

    with patch(
        "rag_chain.RagChain.answer",
        return_value=RESPONSE.copy()
    ):

        app.chat_input[0].set_value(
            question
        ).run()

        verify(app)


def open_conversation(app, conversation_id):

    app.button(
        key=f"archive_{conversation_id}"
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
                    (email_key(account["email"]),)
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


def main():

    service = SecureAuthService()

    repository = ChatRepository()

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(24)

    accounts = []

    try:

        for suffix in ("A", "B"):

            account = service.register(
                f"PERSIST_{suffix}_{token}",
                f"{token}-{suffix.lower()}"
                "@example.invalid",
                password
            )

            accounts.append(account)

        account_a, account_b = accounts

        user_a = account_a["user_id"]

        user_b = account_b["user_id"]

        app = create_app()

        search(app)

        assert app.session_state.conversation_id is None

        assert not repository.list_conversations(
            user_a
        )

        print("[PASS] TC01 Guest chat isolation")

        login(
            app,
            account_a["email"],
            password
        )

        assert not app.session_state.messages

        print("[PASS] TC02 Guest to account isolation")

        search(app)

        conversation_id = (
            app.session_state.conversation_id
        )

        assert type(conversation_id) is int

        messages = repository.get_messages(
            user_a,
            conversation_id
        )

        assert len(messages) == 2

        assert [
            row["role"] for row in messages
        ] == ["user", "assistant"]

        assert messages[1]["content"] == (
            RESPONSE["answer"]
        )

        print("[PASS] TC03 Automatic persistence")

        append_question(
            app,
            "다른 전시도 추천해줘"
        )

        assert (
            app.session_state.conversation_id
            == conversation_id
        )

        assert len(
            repository.get_messages(
                user_a,
                conversation_id
            )
        ) == 4

        print("[PASS] TC04 Append existing conversation")

        app.button(
            key="new_chat"
        ).click().run()

        verify(app)

        assert app.session_state.conversation_id is None

        assert not app.session_state.messages

        assert len(
            repository.list_conversations(user_a)
        ) == 1

        print("[PASS] TC05 New chat preserves history")

        search(app)

        second_id = (
            app.session_state.conversation_id
        )

        assert second_id != conversation_id

        assert len(
            repository.list_conversations(user_a)
        ) == 2

        print("[PASS] TC06 Separate conversation")

        open_conversation(
            app,
            conversation_id
        )

        assert len(
            app.session_state.messages
        ) == 4

        assert (
            app.session_state.conversation_id
            == conversation_id
        )

        restored = (
            app.session_state.messages[1]
        )

        assert restored["role"] == "assistant"

        assert "id" in restored

        assert (
            restored["result"]["answer"]
            == RESPONSE["answer"]
        )

        assert "response" not in restored

        print("[PASS] TC07 Historical result restoration")

        logout(app)

        assert not app.session_state.messages

        assert not app.session_state.archives

        assert app.session_state.conversation_id is None

        assert len(
            repository.list_conversations(user_a)
        ) == 2

        print("[PASS] TC08 Logout preserves database")

        another_app = create_app()

        login(
            another_app,
            account_a["email"],
            password
        )

        assert len(
            another_app.session_state.archives
        ) == 2

        open_conversation(
            another_app,
            conversation_id
        )

        assert len(
            another_app.session_state.messages
        ) == 4

        print("[PASS] TC09 Cross-session persistence")

        logout(another_app)

        login(
            another_app,
            account_b["email"],
            password
        )

        assert not another_app.session_state.archives

        assert not another_app.session_state.messages

        assert not repository.list_conversations(
            user_b
        )

        assert not any(
            button.key == f"archive_{conversation_id}"
            for button in another_app.button
        )

        print("[PASS] TC10 Cross-account isolation")

        with patch(
            "chat_persistence.ChatRepository.save_turn",
            side_effect=RuntimeError(
                "INJECTED_SAVE_FAILURE"
            )
        ):

            search(another_app)

        assert (
            another_app.session_state.conversation_id
            is None
        )

        assert not repository.list_conversations(
            user_b
        )

        assert any(
            "채팅 저장" in warning.value

            for warning in another_app.warning
        )

        print("[PASS] TC11 Save failure handling")

    finally:

        cleanup(accounts)

        print("[PASS] Synthetic accounts cleanup")

    print("\n===== CHAT PERSISTENCE UI SUMMARY =====")

    print("TEST_CASES: 11")
    print("PASSED: 11")
    print("FAILED: 0")
    print("AUTOMATIC_SAVE: PASS")
    print("APPEND_MESSAGE: PASS")
    print("CHAT_RESTORE: PASS")
    print("RELOGIN_RESTORE: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("SAVE_FAILURE_HANDLING: PASS")

    print("[SUCCESS] Persistent chat UI")


if __name__ == "__main__":

    main()
