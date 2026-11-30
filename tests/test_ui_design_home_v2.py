import ast
import sys
import json
import hashlib
import tomllib

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "src/rag")
)

from ui import home


REPORT_DIR = ROOT / "docs/profiling"

CHANGED = {
    "assets/style.css",
    "src/rag/ui/home.py",
    "docker/culturelink/config.toml"
}

HARNESS = """
import streamlit as st
from ui.home import render_home

with st.container(key="cl_home"):
    st.session_state.selected_question = render_home()
"""


def create_app():

    app = AppTest.from_string(
        HARNESS,
        default_timeout=30
    ).run()

    assert not app.exception

    return app


def main():

    print("===== HOME DESIGN V2 VALIDATION =====")

    baseline = json.loads(
        (
            REPORT_DIR / "ui_design_preflight_report.json"
        ).read_text(encoding="utf-8")
    )

    assert baseline["status"] == "PASS"

    css = (
        ROOT / "assets/style.css"
    ).read_text(encoding="utf-8")

    source = (
        ROOT / "src/rag/ui/home.py"
    ).read_text(encoding="utf-8")

    ast.parse(source)

    assert css.count("{") == css.count("}")

    print("[PASS] TC01 Source structure")

    for token in (
        "--brand: #E45B39",
        "--brand-dark: #B84329",
        "--background: #FAF8F5",
        "--sidebar: #F0EDE8"
    ):

        assert token in css

    assert "@import" not in css

    print("[PASS] TC02 Design tokens")

    config = tomllib.loads(
        (
            ROOT / "docker/culturelink/config.toml"
        ).read_text(encoding="utf-8")
    )

    assert config["server"]["enableCORS"]
    assert config["server"]["enableXsrfProtection"]
    assert config["server"]["port"] == 8501
    assert config["theme"]["backgroundColor"] == "#FAF8F5"
    assert config["theme"]["primaryColor"] == "#E45B39"

    print("[PASS] TC03 Theme and security configuration")

    assert home.HERO_TITLE == (
        "오늘은 어떤 문화생활을 즐겨볼까요?"
    )

    assert home.SLOGAN == (
        "당신의 취향에 맞는 문화생활"
    )

    assert home.PLACEHOLDER == (
        "어떤 문화생활을 하고 싶으세요?"
    )

    print("[PASS] TC04 Brand copy")

    with patch.object(
        home, "render_featured_events"
    ) as featured:

        app = create_app()

        assert app.session_state.selected_question is None
        assert featured.called
        assert len(app.text_area) == 1

        print("[PASS] TC05 Home rendering")

        labels = {
            button.key
            for button in app.button
            if button.key
        }

        expected = {
            "quick_" + item[1]
            for item in home.SHORTCUTS
        }

        assert expected <= labels
        assert len(expected) == 6

        print("[PASS] TC06 Shortcut widget compatibility")

        for _, label, prompt in home.SHORTCUTS:

            app = create_app()

            app.button(
                key="quick_" + label
            ).click().run()

            assert not app.exception

            assert (
                app.session_state.selected_question
                == prompt
            )

        print("[PASS] TC07 Shortcut actions: 6/6")

        app = create_app()

        question = "이번 주말 종로구 무료 전시 추천해줘"

        app.text_area[0].set_value(
            question
        )

        submit = next(
            button
            for button in app.button
            if button.label == "검색"
        )

        submit.click().run()

        assert not app.exception

        assert (
            app.session_state.selected_question
            == question
        )

        print("[PASS] TC08 Search form submission")

        app = create_app()

        app.text_area[0].set_value("   ")

        next(
            button
            for button in app.button
            if button.label == "검색"
        ).click().run()

        assert not app.exception

        assert app.session_state.selected_question is None

        print("[PASS] TC09 Empty query rejection")

    assert ":focus-visible" in css
    assert "prefers-reduced-motion" in css
    assert "max-width: 768px" in css
    assert "max-width: 480px" in css

    print("[PASS] TC10 Responsive and accessibility rules")

    preserved = 0

    for item in baseline["source_inventory"]:

        if item["path"] in CHANGED:
            continue

        actual = hashlib.sha256(
            (ROOT / item["path"]).read_bytes()
        ).hexdigest()

        assert actual == item["sha256"], item["path"]

        preserved += 1

    print(
        "[PASS] TC11 Existing application modules preserved:",
        preserved
    )

    assert callable(home.render_featured_events)

    print("[PASS] TC12 Existing featured-event integration")

    report = {
        "task": ["TASK-053-02", "TASK-053-03"],
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "changed_files": sorted(CHANGED),
        "preserved_source_files": preserved,
        "shortcut_tests": 6,
        "design_system_version": "2.0",
        "featured_backend_mocked": True,
        "browser_visual_verified": False,
        "image_rebuilt": False,
        "database_modified_by_test": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    path = (
        REPORT_DIR / "ui_design_home_v2_report.json"
    )

    path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== HOME DESIGN V2 SUMMARY =====")
    print("STATUS: PASS")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("CHANGED_FILES: 3")
    print("PRESERVED_SOURCE_FILES:", preserved)
    print("SHORTCUT_TESTS: 6/6")
    print("DESIGN_SYSTEM_VERSION: 2.0")
    print("BROWSER_VISUAL_VERIFIED: False")
    print("IMAGE_REBUILT: False")
    print("REPORT:", path)
    print("[SUCCESS] TASK-053-02")
    print("[SUCCESS] TASK-053-03")


if __name__ == "__main__":
    main()
