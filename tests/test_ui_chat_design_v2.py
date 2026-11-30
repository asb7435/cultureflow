import sys
import json
import hashlib
from copy import deepcopy

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "src/rag")
)

APP = ROOT / "src/rag/streamlit_app.py"

REPORT_DIR = ROOT / "docs/profiling"

EVENT = {
    "citation_id": "S1",
    "event_key": "SEOUL_999999999",
    "title": "합성 UI 검증용 전시",
    "district": "종로구",
    "category": "전시/미술",
    "venue": "합성 전시장",
    "price": "무료",
    "start_date": "2026-12-01",
    "end_date": "2026-12-31",
    "as_of_date": "2026-11-30",
    "official_url": None,
    "source_url": None
}

RESPONSE = {
    "status": "SUCCESS",
    "answer": "합성 UI 검증 결과",
    "sources": [EVENT],
    "candidate_count": 1,
    "duration_ms": 100,
    "filters": {},
    "retrieval_mode": "HYBRID",
    "personalization_mode": "COLD_START",
    "generation_mode": "LLM_STRUCTURED",
    "validation_status": "PASS",
    "validated_reasons": [
        {
            "citation_id": "S1",
            "reason_text": "검색 조건에 맞는 전시입니다."
        }
    ]
}


def verify(app):
    assert not app.exception, [
        item.message
        for item in app.exception
    ]


def main():
    print("===== CHAT DESIGN V2 VALIDATION =====")

    with (
        patch(
            "ui.home.render_featured_events"
        ),
        patch(
            "image_components.render_poster",
            return_value=False
        ),
        patch(
            "image_components.load_event_images",
            return_value={}
        ),
        patch(
            "rag_chain.RagChain.answer",
            side_effect=lambda *a, **kw:
                deepcopy(RESPONSE)
        ) as answer
    ):
        app = AppTest.from_file(
            str(APP),
            default_timeout=60
        ).run()

        verify(app)

        print("[PASS] TC01 Application rendering")

        assert app.button(
            key="home"
        ).label == "AI 문화생활 추천"

        assert app.button(
            key="saved"
        ).label == "나의 즐겨찾기"

        print("[PASS] TC02 Sidebar navigation")

        assert app.button(
            key="new_chat"
        )

        assert app.button(
            key="login_page"
        )

        print("[PASS] TC03 Header widgets")

        app.button(
            key="quick_전시·미술"
        ).click().run()

        verify(app)

        assert len(
            app.session_state.messages
        ) == 2

        assert answer.call_count == 1

        print("[PASS] TC04 Recommendation request")

        messages = app.session_state.messages

        assert messages[0]["role"] == "user"
        assert messages[1]["role"] == "assistant"

        assert len(app.chat_input) == 1

        print("[PASS] TC05 Chat message rendering")

        message_id = messages[1]["id"]

        event_button = (
            f"{message_id}_{EVENT['event_key']}"
        )

        app.button(
            key=event_button
        ).click().run()

        verify(app)

        assert EVENT["event_key"] in (
            app.session_state.saved_events
        )

        print("[PASS] TC06 Event card favorite action")

        app.button(
            key="saved"
        ).click().run()

        verify(app)

        assert app.session_state.page == "saved"

        saved_key = (
            "saved_page_" + EVENT["event_key"]
        )

        assert app.button(
            key=saved_key
        )

        print("[PASS] TC07 Favorites page")

        app.button(
            key=saved_key
        ).click().run()

        verify(app)

        assert not app.session_state.saved_events

        print("[PASS] TC08 Favorite removal")

        app.button(
            key="home"
        ).click().run()

        verify(app)

        app.chat_input(
            key="chat_question"
        ).set_value(
            "다른 전시 추천해줘"
        ).run()

        verify(app)

        assert len(
            app.session_state.messages
        ) == 4

        assert answer.call_count == 2

        print("[PASS] TC09 Follow-up submission")

        app.button(
            key="new_chat"
        ).click().run()

        verify(app)

        assert not app.session_state.messages

        assert len(
            app.session_state.archives
        ) == 1

        print("[PASS] TC10 New conversation")

        archive_id = (
            app.session_state.archives[0]["id"]
        )

        app.button(
            key="archive_" + archive_id
        ).click().run()

        verify(app)

        assert len(
            app.session_state.messages
        ) == 4

        print("[PASS] TC11 Chat history restoration")

        app.button(
            key="login_page"
        ).click().run()

        verify(app)

        assert app.session_state.page == "login"

        assert app.text_input(
            key="login_email"
        )

        print("[PASS] TC12 Login navigation")

    baseline = json.loads(
        (
            REPORT_DIR
            / "ui_design_preflight_report.json"
        ).read_text(encoding="utf-8")
    )

    protected = {
        "src/rag/session_auth.py",
        "src/rag/chat_persistence.py",
        "src/rag/favorite_persistence.py",
        "src/rag/activity_tracking.py",
        "src/rag/image_repository.py",
        "src/rag/ui/auth.py",
        "src/rag/ui/chat_management.py"
    }

    found = set()

    for item in baseline["source_inventory"]:
        name = item["path"]

        if name not in protected:
            continue

        digest = hashlib.sha256(
            (ROOT / name).read_bytes()
        ).hexdigest()

        assert digest == item["sha256"], name
        found.add(name)

    assert found == protected

    print("[PASS] TC13 Backend modules preserved: 7/7")

    report = {
        "task": [
            "TASK-053-04",
            "TASK-053-05"
        ],
        "status": "PASS",
        "test_cases": 13,
        "passed": 13,
        "failed": 0,
        "protected_modules": sorted(found),
        "rag_backend_mocked": True,
        "poster_backend_mocked": True,
        "guest_session_tested": True,
        "authenticated_browser_tested": False,
        "browser_visual_verified": False,
        "image_rebuilt": False,
        "database_modified_by_test": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    path = (
        REPORT_DIR
        / "ui_chat_design_v2_report.json"
    )

    path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== CHAT DESIGN V2 SUMMARY =====")
    print("STATUS: PASS")
    print("TEST_CASES: 13")
    print("PASSED: 13")
    print("FAILED: 0")
    print("BACKEND_MODULES_PRESERVED: 7/7")
    print("BROWSER_VISUAL_VERIFIED: False")
    print("IMAGE_REBUILT: False")
    print("REPORT:", path)
    print("[SUCCESS] TASK-053-04")
    print("[SUCCESS] TASK-053-05")


if __name__ == "__main__":
    main()
