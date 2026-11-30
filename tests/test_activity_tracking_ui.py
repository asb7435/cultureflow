import os
import sys
import secrets

from pathlib import Path
from uuid import uuid4
from copy import deepcopy
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

from test_chat_persistence_ui import (
    create_app,
    verify,
    login,
    logout,
    open_conversation
)

from test_favorite_service import cleanup

from test_activity_repository import read_actions

from secure_auth_service import SecureAuthService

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


def click_action(app, prefix):

    matches = [
        button for button in app.button
        if button.key
        and button.key.startswith(prefix)
    ]

    assert len(matches) == 1, {
        "prefix": prefix,
        "available_buttons": [
            (button.key, button.label)
            for button in app.button
        ]
    }

    matches[0].click().run()

    verify(app)


def action_types(user_id):

    return [
        row["action_type"]
        for row in read_actions(user_id)
    ]


def new_chat(app):

    app.button(
        key="new_chat"
    ).click().run()

    verify(app)


def main():

    auth = SecureAuthService()

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(12)

    accounts = []

    try:

        # 실제 RAG 응답을 한 번 생성하고
        # UI 테스트에서는 해당 응답을 재사용한다.

        response = RagChain().answer(
            "서울에서 볼 수 있는 전시 추천해줘",
            user_id=None,
            top_k=1
        )

        assert response["status"] == "SUCCESS"

        assert len(response["sources"]) == 1

        source = response["sources"][0]

        event_key = source["event_key"]

        assert source.get("source_url")

        print("[PASS] TC01 Real RAG fixture")
        print("EVENT_KEY:", event_key)

        for suffix in ("A", "B"):

            accounts.append(
                auth.register(
                    f"ACT_UI_{suffix}_{token}",
                    f"{token}-{suffix.lower()}"
                    "@example.invalid",
                    password
                )
            )

        account_a, account_b = accounts

        user_a = account_a["user_id"]

        user_b = account_b["user_id"]

        os.environ[
            "CULTURELINK_ACTIVITY_TRACKING"
        ] = "1"

        # TC02: 게스트 행동 수집 제외

        app = create_app()

        search(app, response)

        assert not read_actions(user_a)

        assert not read_actions(user_b)

        assert not any(
            button.key
            and button.key.startswith("activity_")
            for button in app.button
        )

        print("[PASS] TC02 Guest tracking disabled")

        # TC03: 로그인 자체는 분석 행동이 아니다.

        login(
            app,
            account_a["email"],
            password
        )

        assert not read_actions(user_a)

        print("[PASS] TC03 Login produces no activity")

        # TC04: 검색 + 추천 노출

        search(app, response)

        assert action_types(user_a) == [
            "SEARCH",
            "RECOMMEND"
        ]

        actions = read_actions(user_a)

        assert actions[0]["event_key"] is None

        assert actions[1]["event_key"] == event_key

        conversation_id = (
            app.session_state.conversation_id
        )

        assert conversation_id is not None

        print("[PASS] TC04 Search recommendation capture")

        # TC05: 단순 Rerun은 행동을 생성하지 않는다.

        before = read_actions(user_a)

        app.run()

        verify(app)

        assert read_actions(user_a) == before

        print("[PASS] TC05 Rerun produces no duplicate")

        # TC06: 행사 상세 보기

        click_action(
            app,
            "activity_view_"
        )

        assert action_types(user_a) == [
            "SEARCH",
            "RECOMMEND",
            "VIEW"
        ]

        assert read_actions(user_a)[-1][
            "event_key"
        ] == event_key

        print("[PASS] TC06 Explicit view capture")

        # TC07: 공식 페이지 이동 요청

        click_action(
            app,
            "activity_click_"
        )

        assert action_types(user_a) == [
            "SEARCH",
            "RECOMMEND",
            "VIEW",
            "CLICK"
        ]

        assert read_actions(user_a)[-1][
            "event_key"
        ] == event_key

        print("[PASS] TC07 Outbound request capture")

        # TC08: 기존 대화 복원 시 재수집 방지

        before = read_actions(user_a)

        new_chat(app)

        open_conversation(
            app,
            conversation_id
        )

        assert read_actions(user_a) == before

        print("[PASS] TC08 Restore produces no duplicate")

        # TC09: 검색 실패 제외

        new_chat(app)

        search(
            app,
            {
                "status": "ERROR",
                "answer": "합성 장애 응답",
                "sources": [],
                "validated_reasons": []
            }
        )

        assert read_actions(user_a) == before

        print("[PASS] TC09 Failed search excluded")

        # TC10: 행동 기록 장애 시
        # 사용자 검색 및 채팅 저장은 정상 유지

        new_chat(app)

        with patch(
            "activity_tracking."
            "ActivityRepository.record_search",
            side_effect=RuntimeError(
                "INJECTED_TRACKING_FAILURE"
            )
        ):

            search(app, response)

        assert read_actions(user_a) == before

        assert app.session_state.messages

        assert app.session_state.conversation_id

        print("[PASS] TC10 Tracking failure isolation")

        # TC11: 계정 전환 후 행동 데이터 격리

        logout(app)

        login(
            app,
            account_b["email"],
            password
        )

        search(app, response)

        assert action_types(user_b) == [
            "SEARCH",
            "RECOMMEND"
        ]

        assert read_actions(user_a) == before

        print("[PASS] TC11 Account activity isolation")

        # TC12: 수집 비활성화

        os.environ[
            "CULTURELINK_ACTIVITY_TRACKING"
        ] = "0"

        before_b = read_actions(user_b)

        new_chat(app)

        search(app, response)

        assert read_actions(user_b) == before_b

        assert not any(
            button.key
            and button.key.startswith("activity_")
            for button in app.button
        )

        print("[PASS] TC12 Tracking disabled by configuration")

        # TC13: 민감한 검색 원문 미수집

        rows = (
            read_actions(user_a)
            + read_actions(user_b)
        )

        assert len(rows) == 6

        assert all(
            row["search_query"] is None
            for row in rows
        )

        print("[PASS] TC13 Activity data minimization")

    finally:

        os.environ[
            "CULTURELINK_ACTIVITY_TRACKING"
        ] = "0"

        for account in accounts:

            cleanup(account)

        print("[PASS] Synthetic accounts cleanup")

    print("\n===== ACTIVITY UI SUMMARY =====")

    print("TEST_CASES: 13")
    print("PASSED: 13")
    print("FAILED: 0")
    print("SEARCH_CAPTURE: PASS")
    print("RECOMMEND_CAPTURE: PASS")
    print("VIEW_CAPTURE: PASS")
    print("OUTBOUND_REQUEST_CAPTURE: PASS")
    print("RERUN_DEDUPLICATION: PASS")
    print("RESTORE_DEDUPLICATION: PASS")
    print("FAILURE_ISOLATION: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("TRACKING_CONFIGURATION: PASS")
    print("DATA_MINIMIZATION: PASS")

    print("[SUCCESS] Activity UI integration")


if __name__ == "__main__":

    main()
