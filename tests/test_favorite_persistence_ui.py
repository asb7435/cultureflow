import sys
import secrets

from pathlib import Path
from uuid import uuid4
from unittest.mock import patch
from copy import deepcopy

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

from test_chat_persistence_ui import (
    create_app,
    verify,
    login,
    logout
)

from test_favorite_service import cleanup

from secure_auth_service import SecureAuthService
from favorite_repository import FavoriteRepository
from favorite_service import FavoriteService
from mysql_client import transaction
from rag_chain import RagChain


def search(app, response):

    with patch(
        "rag_chain.RagChain.answer",
        return_value=deepcopy(response)
    ):

        app.button(
            key="quick_전시·미술"
        ).click().run()

        verify(app)


def click_favorite(app, event_key):

    matches = [
        button
        for button in app.button
        if button.key
        and event_key in button.key
        and (
            "저장" in button.label
            or "취소" in button.label
        )
    ]

    assert len(matches) == 1, {
        "event_key": event_key,
        "available_buttons": [
            (button.key, button.label)
            for button in app.button
        ]
    }

    matches[0].click().run()

    verify(app)


def open_saved(app):

    app.button(
        key="saved"
    ).click().run()

    verify(app)

    assert app.session_state.page == "saved"


def get_actions(user_id, event_key):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    action_type,
                    search_query
                FROM user_events
                WHERE user_id = %s
                  AND event_key = %s
                  AND action_type IN (
                      'FAVORITE',
                      'UNFAVORITE'
                  )
                ORDER BY activity_id
                """,
                (user_id, event_key)
            )

            rows = cursor.fetchall()

    assert all(
        row["search_query"] is None
        for row in rows
    )

    return [
        row["action_type"]
        for row in rows
    ]


def main():

    auth = SecureAuthService()

    repository = FavoriteRepository()

    service = FavoriteService()

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(12)

    accounts = []

    try:

        # TC01: 실제 RAG 응답 확보

        response = RagChain().answer(
            "서울에서 볼 수 있는 전시 추천해줘",
            user_id=None,
            top_k=1
        )

        assert response["status"] == "SUCCESS", {
            "status": response.get("status")
        }

        assert len(response["sources"]) == 1

        source = response["sources"][0]

        event_key = source["event_key"]

        print(
            "[PASS] TC01 Real RAG response fixture"
        )

        print("EVENT_KEY:", event_key)

        # 실제 개인정보를 사용하지 않는
        # 합성 테스트 계정 두 개 생성

        for suffix in ("A", "B"):

            account = auth.register(
                f"BOOKMARK_{suffix}_{token}",
                f"{token}-{suffix.lower()}"
                "@example.invalid",
                password
            )

            accounts.append(account)

        account_a, account_b = accounts

        user_a = account_a["user_id"]

        user_b = account_b["user_id"]

        # TC02: 게스트 행사 저장

        app = create_app()

        search(app, response)

        click_favorite(app, event_key)

        assert event_key in (
            app.session_state.saved_events
        )

        assert not repository.list_favorites(
            user_a
        )

        assert not repository.list_favorites(
            user_b
        )

        print(
            "[PASS] TC02 Guest session-only favorite"
        )

        # TC03: 게스트 저장 상태와 로그인 계정 분리

        login(
            app,
            account_a["email"],
            password
        )

        assert not app.session_state.saved_events

        assert not repository.list_favorites(
            user_a
        )

        print(
            "[PASS] TC03 Guest account isolation"
        )

        # TC04: 실제 행사 저장 버튼 클릭

        search(app, response)

        click_favorite(app, event_key)

        assert repository.is_favorite(
            user_a,
            event_key
        )

        assert event_key in (
            app.session_state.saved_events
        )

        assert get_actions(
            user_a,
            event_key
        ) == ["FAVORITE"]

        print(
            "[PASS] TC04 UI favorite persistence"
        )

        # TC05: 저장한 행사 목록 표시

        open_saved(app)

        saved = app.session_state.saved_events

        assert event_key in saved

        assert saved[event_key]["title"]

        assert saved[event_key]["start_date"]

        assert saved[event_key]["end_date"]

        print(
            "[PASS] TC05 Saved event rendering"
        )

        # TC06: 로그아웃 후 DB 데이터 유지

        logout(app)

        assert not app.session_state.saved_events

        assert repository.is_favorite(
            user_a,
            event_key
        )

        print(
            "[PASS] TC06 Logout preserves favorites"
        )

        # TC07: 별도 세션에서 로그인 및 복원

        another_app = create_app()

        login(
            another_app,
            account_a["email"],
            password
        )

        assert event_key in (
            another_app.session_state.saved_events
        )

        assert (
            another_app.session_state.saved_events
            [event_key]["title"]
            ==
            service.load_saved_events(user_a)
            [event_key]["title"]
        )

        print(
            "[PASS] TC07 Cross-session restoration"
        )

        # TC08: 저장한 행사 화면에서 저장 취소

        open_saved(another_app)

        click_favorite(
            another_app,
            event_key
        )

        assert not repository.is_favorite(
            user_a,
            event_key
        )

        assert event_key not in (
            another_app.session_state.saved_events
        )

        assert get_actions(
            user_a,
            event_key
        ) == [
            "FAVORITE",
            "UNFAVORITE"
        ]

        print(
            "[PASS] TC08 UI favorite removal"
        )

        # TC09: 다시 저장한 후 계정 전환

        another_app.button(
            key="new_chat"
        ).click().run()

        verify(another_app)

        search(another_app, response)

        click_favorite(
            another_app,
            event_key
        )

        assert repository.is_favorite(
            user_a,
            event_key
        )

        logout(another_app)

        login(
            another_app,
            account_b["email"],
            password
        )

        assert not (
            another_app.session_state.saved_events
        )

        assert not repository.is_favorite(
            user_b,
            event_key
        )

        print(
            "[PASS] TC09 Cross-account isolation"
        )

        # TC10: 저장 장애 발생 시 상태 유지

        search(another_app, response)

        with patch(
            "favorite_persistence."
            "FavoriteService.set_favorite",
            side_effect=RuntimeError(
                "INJECTED_FAVORITE_FAILURE"
            )
        ):

            click_favorite(
                another_app,
                event_key
            )

        assert not repository.is_favorite(
            user_b,
            event_key
        )

        assert event_key not in (
            another_app.session_state.saved_events
        )

        assert not get_actions(
            user_b,
            event_key
        )

        assert any(
            "저장 상태" in item.value
            for item in another_app.warning
        )

        print(
            "[PASS] TC10 Mutation failure handling"
        )

        # TC11: 사용자별 행동 이력 최종 검증

        assert get_actions(
            user_a,
            event_key
        ) == [
            "FAVORITE",
            "UNFAVORITE",
            "FAVORITE"
        ]

        assert not get_actions(
            user_b,
            event_key
        )

        assert repository.is_favorite(
            user_a,
            event_key
        )

        print(
            "[PASS] TC11 Activity consistency"
        )

    finally:

        for account in accounts:

            cleanup(account)

        print(
            "[PASS] Synthetic accounts cleanup"
        )

    print(
        "\n===== FAVORITE UI SUMMARY ====="
    )

    print("TEST_CASES: 11")
    print("PASSED: 11")
    print("FAILED: 0")
    print("UI_SAVE: PASS")
    print("UI_REMOVE: PASS")
    print("PERSISTENT_RESTORE: PASS")
    print("GUEST_ISOLATION: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("FAILURE_HANDLING: PASS")
    print("ACTIVITY_CONSISTENCY: PASS")

    print(
        "[SUCCESS] Favorite UI integration"
    )


if __name__ == "__main__":

    main()
