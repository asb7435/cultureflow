import sys
import json
import hashlib

from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from unittest.mock import patch, Mock

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

from ui import explore

APP = ROOT / "src/rag/streamlit_app.py"

REPORT_DIR = ROOT / "docs/profiling"

FACETS = {
    "districts": ["종로구", "용산구"],
    "categories": ["전시/미술", "클래식"]
}


def verify(app):
    assert not app.exception, [
        item.message
        for item in app.exception
    ]


def fixture():
    today = explore.today_kst()

    return {
        "event_key": "SEOUL_999999998",
        "title": "합성 문화생활 검증 전시",
        "district": "종로구",
        "category": "전시/미술",
        "venue": "합성 전시장",
        "price": "무료",
        "price_type": "FREE",
        "min_price": 0,
        "max_price": 0,
        "fee_text": "무료",
        "is_price_searchable": True,
        "start_date": today.isoformat(),
        "end_date": (
            today + timedelta(days=30)
        ).isoformat(),
        "as_of_date": today.isoformat(),
        "official_url": None,
        "source_url": None,
        "image_url": None
    }


def main():
    print("===== AUTH EXPLORE V2 VALIDATION =====")

    filters = explore.default_filters()

    filters.update({
        "keyword": "미술' OR 1=1 --",
        "district": "종로구",
        "category": "전시/미술",
        "price_type": "FREE",
        "max_budget": 20000
    })

    sql, parameters = explore.build_query(filters)

    assert filters["keyword"] not in sql
    assert filters["keyword"] in parameters
    assert sql.count("?") == len(parameters)

    assert "district = ?" in sql
    assert "category = ?" in sql

    print("[PASS] TC01 Parameterized SQL")

    assert "end_date >= CAST(? AS DATE)" in sql
    assert "start_date <= CAST(? AS DATE)" in sql

    assert "is_price_searchable = TRUE" in sql
    assert "max_price <= ?" in sql

    print("[PASS] TC02 Date and budget filters")

    invalid_cases = [
        {"max_budget": -1},
        {"price_type": "INVALID"},
        {"start_date": "1900-01-01"},
        {"end_date": "1900-01-01"}
    ]

    for changes in invalid_cases:
        try:
            explore.build_query({
                **filters,
                **changes
            })

        except ValueError:
            pass

        else:
            raise AssertionError(
                "Invalid filter accepted"
            )

    print("[PASS] TC03 Invalid filter rejection")

    event = fixture()

    repository = Mock()

    repository.execute.return_value = [
        {
            **event,
            "event_key": f"SEOUL_{number}"
        }
        for number in range(13)
    ]

    rows, has_next = explore.search_events(
        filters,
        page=1,
        repository=repository
    )

    assert len(rows) == 12
    assert has_next

    query, args = (
        repository.execute.call_args.args
    )

    assert "OFFSET 12" in query
    assert "LIMIT 13" in query

    print("[PASS] TC04 Pagination")

    with (
        patch(
            "ui.home.render_featured_events"
        ),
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
            "rag_chain.RagChain.answer"
        ) as rag
    ):
        app = AppTest.from_file(
            str(APP),
            default_timeout=60
        ).run()

        verify(app)

        app.button(
            key="login_page"
        ).click().run()

        verify(app)

        assert app.session_state.page == "login"

        assert app.text_input(
            key="login_email"
        )

        assert app.text_input(
            key="login_password"
        )

        print("[PASS] TC05 Login UI")

        app.button(
            key="show_signup"
        ).click().run()

        verify(app)

        assert app.text_input(
            key="signup_name"
        )

        assert app.text_input(
            key="signup_email"
        )

        assert app.text_input(
            key="signup_confirmation"
        )

        print("[PASS] TC06 Signup UI")

        app.button(
            key="show_login"
        ).click().run()

        verify(app)

        assert app.text_input(
            key="login_email"
        )

        app.button(
            key="auth_home"
        ).click().run()

        verify(app)

        assert app.session_state.page == "chat"

        print("[PASS] TC07 Auth navigation")

        app.button(
            key="explore"
        ).click().run()

        verify(app)

        assert app.session_state.page == "explore"

        assert search.called

        print("[PASS] TC08 Explore page routing")

        app.text_input(
            key="explore_keyword"
        ).set_value("미술")

        app.selectbox(
            key="explore_district"
        ).set_value("종로구")

        app.selectbox(
            key="explore_category"
        ).set_value("전시/미술")

        app.selectbox(
            key="explore_price"
        ).set_value("무료")

        next(
            button
            for button in app.button
            if button.label == "검색하기"
        ).click().run()

        verify(app)

        applied = (
            app.session_state.explore_filters
        )

        assert applied["keyword"] == "미술"
        assert applied["district"] == "종로구"
        assert applied["category"] == "전시/미술"
        assert applied["price_type"] == "FREE"

        print("[PASS] TC09 Search filter submission")

        app.button(
            key="explore_next"
        ).click().run()

        verify(app)

        assert app.session_state.explore_page == 1

        app.button(
            key="explore_previous"
        ).click().run()

        verify(app)

        assert app.session_state.explore_page == 0

        print("[PASS] TC10 Page navigation")

        favorite_key = (
            "explore_0_" + event["event_key"]
        )

        app.button(
            key=favorite_key
        ).click().run()

        verify(app)

        assert event["event_key"] in (
            app.session_state.saved_events
        )

        print("[PASS] TC11 Explore favorite integration")

        app.button(
            key="saved"
        ).click().run()

        verify(app)

        app.button(
            key="saved_page_" + event["event_key"]
        ).click().run()

        verify(app)

        assert not app.session_state.saved_events

        print("[PASS] TC12 Saved event removal")

        assert rag.call_count == 0

        print("[PASS] TC13 No LLM invocation")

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

    print("[PASS] TC14 Backend preservation")

    # One actual read-only Trino query.
    # No account creation and no LLM request.

    live_filters = explore.default_filters()

    live_rows, live_next = (
        explore.search_events(live_filters)
    )

    assert len(live_rows) <= explore.PAGE_SIZE

    start = live_filters["start_date"]
    end = live_filters["end_date"]

    assert all(
        row["end_date"] >= start
        and row["start_date"] <= end
        and "price" in row
        for row in live_rows
    )

    print(
        "[PASS] TC15 Live Trino search | ROWS:",
        len(live_rows),
        "| HAS_NEXT:", live_next
    )

    report = {
        "task": [
            "TASK-053-06",
            "TASK-053-07"
        ],
        "status": "PASS",
        "test_cases": 15,
        "passed": 15,
        "failed": 0,
        "live_trino_query_verified": True,
        "live_result_count": len(live_rows),
        "llm_invocations": 0,
        "backend_modules_preserved": len(found),
        "authentication_ui_verified": True,
        "authentication_transaction_retested": False,
        "browser_visual_verified": False,
        "image_rebuilt": False,
        "database_modified_by_test": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    path = (
        REPORT_DIR
        / "ui_auth_explore_v2_report.json"
    )

    path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== AUTH EXPLORE SUMMARY =====")
    print("STATUS: PASS")
    print("TEST_CASES: 15")
    print("PASSED: 15")
    print("FAILED: 0")
    print("LIVE_TRINO_SEARCH: PASS")
    print("LIVE_RESULT_COUNT:", len(live_rows))
    print("LLM_INVOCATIONS: 0")
    print("BACKEND_MODULES_PRESERVED: 6/6")
    print("BROWSER_VISUAL_VERIFIED: False")
    print("IMAGE_REBUILT: False")
    print("REPORT:", path)
    print("[SUCCESS] TASK-053-06")
    print("[SUCCESS] TASK-053-07")


if __name__ == "__main__":
    main()
