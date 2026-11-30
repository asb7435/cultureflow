import os
import sys

from pathlib import Path

os.environ["CULTURELINK_DEMO_MODE"] = "1"

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

APP = ROOT / "src/rag/streamlit_app.py"


def verify(app):

    assert not app.exception, [
        str(item) for item in app.exception
    ]


def main():

    app = AppTest.from_file(
        str(APP),
        default_timeout=180
    )

    app.run()

    verify(app)

    assert app.session_state.messages == []

    assert len(app.text_area) == 1

    print("[PASS] TC01 Brand home")

    app.button(
        key="quick_전시·미술"
    ).click().run()

    verify(app)

    assert len(
        app.session_state.messages
    ) == 2

    result = (
        app.session_state.messages[-1]["result"]
    )

    assert result["status"] == "SUCCESS", result

    assert result["sources"]

    assert all(
        row["category"] == "전시/미술"
        for row in result["sources"]
    )

    print(
        "[PASS] TC02 Quick search",
        "| RESULTS:", len(result["sources"])
    )

    assert len(app.chat_input) == 1

    app.chat_input[0].set_value(
        "영등포구 무료 전시 추천해줘"
    ).run()

    verify(app)

    message = (
        app.session_state.messages[-1]
    )

    result = message["result"]

    assert result["status"] == "SUCCESS"

    assert result["sources"]

    assert all(
        source["district"] == "영등포구"
        and source["price_type"] == "FREE"
        for source in result["sources"]
    )

    print("[PASS] TC03 Live RAG chat")

    source = result["sources"][0]

    save_key = (
        message["id"]
        + "_"
        + source["event_key"]
    )

    app.button(
        key=save_key
    ).click().run()

    verify(app)

    assert source["event_key"] in (
        app.session_state.saved_events
    )

    print("[PASS] TC04 Save event")

    app.button(
        key="saved"
    ).click().run()

    verify(app)

    assert app.session_state.page == "saved"

    assert len(
        app.session_state.saved_events
    ) == 1

    print("[PASS] TC05 Saved event page")

    app.button(
        key="saved_page_" + source["event_key"]
    ).click().run()

    verify(app)

    assert not app.session_state.saved_events

    print("[PASS] TC06 Remove saved event")

    app.button(
        key="new_chat"
    ).click().run()

    verify(app)

    assert not app.session_state.messages

    assert len(
        app.session_state.archives
    ) == 1

    print("[PASS] TC07 New chat and archive")

    archive = app.session_state.archives[0]

    app.button(
        key="archive_" + archive["id"]
    ).click().run()

    verify(app)

    assert len(
        app.session_state.messages
    ) == 4

    print("[PASS] TC08 Restore conversation")

    app.chat_input[0].set_value(
        "내일 오후 무료 전시"
    ).run()

    verify(app)

    result = (
        app.session_state.messages[-1]["result"]
    )

    assert result["status"] == (
        "CLARIFICATION_REQUIRED"
    )

    print("[PASS] TC09 Clarification UI")

    print("\n===== CULTURELINK UI SUMMARY =====")
    print("TEST_CASES: 9")
    print("PASSED: 9")
    print("FAILED: 0")
    print("BRAND: Culture Link")
    print("FRAMEWORK: Streamlit")
    print("RAG_CONNECTION: PASS")
    print("SAVED_EVENTS: PASS")
    print("CHAT_HISTORY: PASS")
    print("[SUCCESS] CultureLink UI validation")


if __name__ == "__main__":

    main()
