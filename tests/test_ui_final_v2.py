import sys
import json
import hashlib

from copy import deepcopy
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))

from ui import explore

from test_ui_chat_design_v2 import RESPONSE
from test_ui_auth_explore_v2 import fixture, FACETS

APP = ROOT / "src/rag/streamlit_app.py"

REPORT_DIR = ROOT / "docs/profiling"

REPORT = REPORT_DIR / "ui_final_v2_report.json"


def verify(app):
    assert not app.exception, [
        item.message for item in app.exception
    ]


def create_app():
    app = AppTest.from_file(
        str(APP),
        default_timeout=60
    ).run()

    verify(app)
    return app


def click(app, key):
    app.button(key=key).click().run()
    verify(app)


def submit_filters(app):
    next(
        item for item in app.button
        if item.label == "검색하기"
    ).click().run()

    verify(app)


def main():
    print("===== FINAL UI INTEGRATION =====")

    evidence = {
        "ui_design_preflight_report.json": 7,
        "ui_design_home_v2_report.json": 12,
        "ui_chat_design_v2_report.json": 13,
        "ui_auth_explore_v2_report.json": 15
    }

    evidence_hashes = {}

    for name, passed in evidence.items():
        path = REPORT_DIR / name

        report = json.loads(
            path.read_text(encoding="utf-8")
        )

        assert report["status"] == "PASS"
        assert report["passed"] == passed

        evidence_hashes[name] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

    print("[PASS] TC01 Previous UI validation evidence")

    event = fixture()

    with (
        patch("ui.home.render_featured_events"),
        patch(
            "ui.explore.load_facets",
            return_value=FACETS
        ),
        patch(
            "ui.explore.search_events",
            return_value=([event], True)
        ) as search,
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
            return_value=deepcopy(RESPONSE)
        ) as rag
    ):
        app = create_app()

        for key in (
            "home", "explore", "saved",
            "new_chat", "login_page"
        ):
            assert app.button(key=key)

        print("[PASS] TC02 Home and navigation inventory")

        click(app, "quick_전시·미술")

        assert len(app.session_state.messages) == 2
        assert rag.call_count == 1

        print("[PASS] TC03 AI recommendation flow")

        message_id = app.session_state.messages[1]["id"]
        event_key = RESPONSE["sources"][0]["event_key"]

        click(
            app,
            f"{message_id}_{event_key}"
        )

        assert event_key in app.session_state.saved_events

        click(app, "saved")
        click(app, "saved_page_" + event_key)

        assert not app.session_state.saved_events

        print("[PASS] TC04 Favorite add and remove")

        click(app, "new_chat")

        assert not app.session_state.messages
        assert len(app.session_state.archives) == 1

        archive_id = app.session_state.archives[0]["id"]

        click(app, "archive_" + archive_id)

        assert len(app.session_state.messages) == 2

        print("[PASS] TC05 Conversation restoration")

        click(app, "explore")

        app.text_input(
            key="explore_keyword"
        ).set_value("미술")

        app.selectbox(
            key="explore_district"
        ).set_value("종로구")

        submit_filters(app)

        assert app.session_state.explore_filters[
            "keyword"
        ] == "미술"

        click(app, "home")
        click(app, "explore")

        assert app.text_input(
            key="explore_keyword"
        ).value == "미술"

        assert app.selectbox(
            key="explore_district"
        ).value == "종로구"

        print("[PASS] TC06 Applied filter restoration")

        before = deepcopy(
            app.session_state.explore_filters
        )

        today = explore.today_kst()

        app.date_input(
            key="explore_start"
        ).set_value(
            today + timedelta(days=2)
        )

        app.date_input(
            key="explore_end"
        ).set_value(today)

        calls_before = search.call_count

        submit_filters(app)

        assert app.warning

        assert search.call_count == calls_before

        assert (
            app.session_state.explore_filters
            == before
        )

        print("[PASS] TC07 Invalid dates do not query old results")

        app.date_input(
            key="explore_start"
        ).set_value(today)

        app.date_input(
            key="explore_end"
        ).set_value(
            today + timedelta(days=30)
        )

        submit_filters(app)

        print("[PASS] TC08 Date validation recovery")

        click(app, "explore_next")
        assert app.session_state.explore_page == 1

        click(app, "explore_previous")
        assert app.session_state.explore_page == 0

        print("[PASS] TC09 Pagination")

        search.return_value = ([], False)

        app.run()
        verify(app)

        assert any(
            "조건에 맞는 문화행사가 없어요" in item.value
            for item in app.info
        )

        assert app.button(
            key="explore_next"
        ).disabled

        print("[PASS] TC10 Empty search state")

        search.side_effect = RuntimeError(
            "synthetic_backend_error"
        )

        app.run()
        verify(app)

        assert any(
            "문화생활 검색 중 문제가 발생했습니다" in item.value
            for item in app.error
        )

        assert all(
            "synthetic_backend_error" not in item.value
            for item in app.error
        )

        search.side_effect = None
        search.return_value = ([event], False)

        print("[PASS] TC11 Search failure isolation")

        click(app, "login_page")

        assert app.text_input(key="login_email")

        click(app, "show_signup")

        assert app.text_input(key="signup_confirmation")

        click(app, "show_login")
        click(app, "auth_home")

        assert app.session_state.page == "chat"

        print("[PASS] TC12 Authentication navigation")

        for status, expected in (
            ("ERROR", "error"),
            ("EMPTY", "info"),
            ("CLARIFICATION_REQUIRED", "warning")
        ):
            rag.return_value = {
                "status": status,
                "answer": "합성 상태 검증 메시지",
                "sources": [],
                "validated_reasons": []
            }

            app = create_app()

            click(app, "quick_전시·미술")

            messages = getattr(app, expected)

            assert any(
                "합성 상태 검증 메시지" in item.value
                for item in messages
            )

            assert len(app.chat_input) == 1

        print("[PASS] TC13 RAG response states: 3/3")

    css = (
        ROOT / "assets/style.css"
    ).read_text(encoding="utf-8")

    assert css.count("{") == css.count("}")

    for rule in (
        "CultureLink Final UX V2",
        "max-width: 480px",
        "max-width: 768px",
        "min-height: 44px",
        "focus-visible",
        "prefers-reduced-motion"
    ):
        assert rule in css

    print("[PASS] TC14 Responsive and accessibility rules")

    source = APP.read_text(encoding="utf-8")

    assert 'key=f"cl_user_message_{position}"' in source
    assert 'key="cl_user_message_" + uuid4().hex' not in source

    print("[PASS] TC15 Stable chat component keys")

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
        "src/rag/ui/chat_management.py",
        "docker/culturelink/Dockerfile"
    }

    found = set()

    for item in baseline["source_inventory"]:
        name = item["path"]

        if name not in protected:
            continue

        actual = hashlib.sha256(
            (ROOT / name).read_bytes()
        ).hexdigest()

        assert actual == item["sha256"], name
        found.add(name)

    assert found == protected

    print("[PASS] TC16 Protected modules: 7/7")

    filters = explore.default_filters()

    filters["price_type"] = "FREE"
    filters["max_budget"] = 20000

    rows, has_next = explore.search_events(filters)

    assert rows, "NO_LIVE_FREE_EVENTS"

    assert len(rows) <= explore.PAGE_SIZE

    assert all(
        row["price_type"] == "FREE"
        and row["is_price_searchable"]
        and row["max_price"] is not None
        and row["max_price"] <= 20000
        and row["end_date"] >= filters["start_date"]
        and row["start_date"] <= filters["end_date"]
        for row in rows
    )

    print(
        "[PASS] TC17 Live filtered Trino query",
        "| ROWS:", len(rows),
        "| HAS_NEXT:", has_next
    )

    for name, expected in evidence_hashes.items():
        assert hashlib.sha256(
            (REPORT_DIR / name).read_bytes()
        ).hexdigest() == expected

    print("[PASS] TC18 Historical UI evidence preserved")

    report = {
        "task": [
            "TASK-053-08",
            "TASK-053-09",
            "TASK-053-10"
        ],
        "status": "PASS_WITH_LIMITATION",
        "test_cases": 18,
        "passed": 18,
        "failed": 0,
        "host_ui_implementation_complete": True,
        "protected_modules": sorted(found),
        "historical_evidence_sha256": evidence_hashes,
        "live_filtered_trino_query_verified": True,
        "live_result_count": len(rows),
        "rag_mocked": True,
        "poster_mocked": True,
        "browser_visual_verified": False,
        "mobile_browser_verified": False,
        "accessibility_audit_performed": False,
        "image_rebuilt": False,
        "database_modified_by_test": False,
        "next_task": "TASK-054",
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== FINAL UI SUMMARY =====")
    print("STATUS: PASS_WITH_LIMITATION")
    print("TEST_CASES: 18")
    print("PASSED: 18")
    print("FAILED: 0")
    print("HOST_UI_IMPLEMENTATION_COMPLETE: True")
    print("LIVE_TRINO_QUERY: PASS")
    print("PROTECTED_MODULES: 7/7")
    print("BROWSER_VISUAL_VERIFIED: False")
    print("MOBILE_BROWSER_VERIFIED: False")
    print("IMAGE_REBUILT: False")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-053-08")
    print("[SUCCESS] TASK-053-09 CSS IMPLEMENTATION")
    print("[SUCCESS] TASK-053-10 HOST INTEGRATION")
    print("[SUCCESS] TASK-053 HOST UI COMPLETE")
    print("NEXT_TASK: TASK-054")


if __name__ == "__main__":
    main()
