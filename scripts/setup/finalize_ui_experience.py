import ast
import json
import shutil

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

APP = ROOT / "src/rag/streamlit_app.py"
EXPLORE = ROOT / "src/rag/ui/explore.py"
IMAGES = ROOT / "src/rag/image_components.py"
CSS = ROOT / "assets/style.css"

TARGETS = [APP, EXPLORE, IMAGES, CSS]

MARKER = "/* CultureLink Final UX V2 */"


FILTER_FUNCTION = '''
def render_filters(facets):
    today = today_kst()

    applied = st.session_state.explore_filters

    districts = [None] + facets["districts"]
    categories = [None] + facets["categories"]

    district_default = applied.get("district")

    category_default = applied.get("category")

    if district_default not in districts:
        district_default = None

    if category_default not in categories:
        category_default = None

    price_default = next(
        (
            label
            for label, value in PRICE_TYPES.items()
            if value == applied.get("price_type")
        ),
        "전체"
    )

    budget_default = applied.get("max_budget")

    if budget_default not in BUDGETS:
        budget_default = None

    start_default = max(
        today,
        date.fromisoformat(applied["start_date"])
    )

    end_default = max(
        start_default,
        date.fromisoformat(applied["end_date"])
    )

    with st.form("cl_explore_filters"):
        keyword = st.text_input(
            "행사명 검색",
            value=applied.get("keyword", ""),
            placeholder="전시, 공연, 축제 등을 검색하세요.",
            max_chars=100,
            key="explore_keyword"
        )

        left, middle, right = st.columns(3)

        with left:
            district = st.selectbox(
                "지역",
                districts,
                index=districts.index(district_default),
                format_func=option_label,
                key="explore_district"
            )

        with middle:
            category = st.selectbox(
                "카테고리",
                categories,
                index=categories.index(category_default),
                format_func=option_label,
                key="explore_category"
            )

        with right:
            price = st.selectbox(
                "관람료",
                list(PRICE_TYPES),
                index=list(PRICE_TYPES).index(price_default),
                key="explore_price"
            )

        left, middle, right = st.columns(3)

        with left:
            start = st.date_input(
                "시작일",
                value=start_default,
                min_value=today,
                key="explore_start"
            )

        with middle:
            end = st.date_input(
                "종료일",
                value=end_default,
                min_value=today,
                key="explore_end"
            )

        with right:
            budget = st.selectbox(
                "최대 예산",
                BUDGETS,
                index=BUDGETS.index(budget_default),
                format_func=budget_label,
                key="explore_budget"
            )

        submitted = st.form_submit_button(
            "검색하기",
            icon=":material/search:",
            type="primary",
            width="stretch"
        )

    if not submitted:
        return True

    filters = {
        "keyword": keyword,
        "district": district,
        "category": category,
        "price_type": PRICE_TYPES[price],
        "max_budget": budget,
        "start_date": start.isoformat(),
        "end_date": end.isoformat()
    }

    try:
        filters = normalize_filters(filters)

    except ValueError:
        st.warning(
            "시작일과 종료일을 확인해주세요. "
            "검색 종료일은 시작일보다 빠를 수 없습니다."
        )
        return False

    st.session_state.explore_filters = filters
    st.session_state.explore_page = 0

    return True
'''


EXTENSION = r'''
/* CultureLink Final UX V2 */

.stApp button,
.stApp a {
    touch-action: manipulation;
}

.stApp input:focus-visible,
.stApp textarea:focus-visible,
.stApp [role="combobox"]:focus-visible {
    outline: 2px solid var(--brand-dark);
    outline-offset: 2px;
}

.stApp button:disabled {
    opacity: .55;
    cursor: not-allowed;
}

[data-testid="stAlert"] {
    border-radius: 14px;
}

[data-testid="stSpinner"] {
    color: var(--muted);
}

[data-testid="stChatInput"] {
    background: var(--surface);
    border-radius: 18px;
}

.st-key-cl_explore img,
.st-key-cl_featured img {
    object-fit: contain;
    border-radius: 12px;
}

[class*="st-key-cl_event_"] {
    min-width: 0;
    overflow-wrap: anywhere;
}

@media (max-width: 768px) {
    .st-key-cl_home,
    .st-key-cl_chat,
    .st-key-cl_auth,
    .st-key-cl_explore {
        width: 100%;
        min-width: 0;
        max-width: 100%;
    }

    .st-key-cl_home textarea,
    .st-key-cl_auth input,
    .st-key-cl_explore input,
    [data-testid="stChatInput"] textarea {
        font-size: 16px !important;
    }

    .st-key-cl_chat button,
    .st-key-cl_auth button,
    .st-key-cl_explore button,
    .st-key-cl_shortcuts button,
    .st-key-cl_header button {
        min-height: 44px !important;
    }

    .st-key-cl_explore
    [data-testid="stHorizontalBlock"] {
        flex-wrap: wrap;
    }

    [class*="st-key-cl_event_"]
    [data-testid="stColumn"] {
        min-width: min(100%, 180px);
    }
}

@media (max-width: 480px) {
    .st-key-cl_header {
        padding-bottom: 10px;
    }

    .st-key-cl_featured
    [data-testid="stHorizontalBlock"],
    .st-key-cl_shortcuts
    [data-testid="stHorizontalBlock"] {
        flex-wrap: wrap;
    }

    .st-key-cl_featured
    [data-testid="stColumn"] {
        flex: 1 1 100% !important;
        width: 100% !important;
        min-width: 0;
    }

    .st-key-cl_shortcuts
    [data-testid="stColumn"] {
        flex: 1 1 42% !important;
        min-width: 120px;
    }

    [class*="st-key-cl_event_"]
    [data-testid="stColumn"] {
        flex: 1 1 100% !important;
        width: 100% !important;
        min-width: 0;
    }

    .st-key-cl_explore [data-testid="stForm"] {
        padding: 12px;
    }

    .cl-chat-heading {
        padding-bottom: 12px;
    }
}
'''


def replace_exact(source, old, new):
    assert source.count(old) == 1, (
        "UNEXPECTED_SOURCE_STRUCTURE",
        old
    )
    return source.replace(old, new, 1)


def replace_function(source, name, replacement):
    matches = [
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef)
        and node.name == name
    ]

    assert len(matches) == 1, name

    node = matches[0]
    lines = source.splitlines(keepends=True)

    lines[
        node.lineno - 1:node.end_lineno
    ] = [replacement.strip() + "\n"]

    return "".join(lines)


def function_map(source):
    return {
        node.name: ast.dump(node)
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef)
    }


def verify_unchanged_functions(old, new, allowed):
    before = function_map(old)
    after = function_map(new)

    assert set(before) == set(after)

    for name in before:
        if name not in allowed:
            assert before[name] == after[name], name


def save(path, source):
    temporary = path.with_suffix(
        path.suffix + ".tmp"
    )

    temporary.write_text(
        source,
        encoding="utf-8"
    )

    temporary.chmod(
        path.stat().st_mode & 0o777
    )

    temporary.replace(path)


def main():
    report = json.loads(
        (
            ROOT / "docs/profiling"
            / "ui_auth_explore_v2_report.json"
        ).read_text(encoding="utf-8")
    )

    assert report["status"] == "PASS"
    assert report["passed"] == 15

    original = {
        path: path.read_text(encoding="utf-8")
        for path in TARGETS
    }

    if MARKER in original[CSS]:
        print("[SKIP] Final UX already applied")
        return

    app = original[APP]

    app = replace_exact(
        app,
        '    for message in st.session_state.messages:\n'
        '        role = message["role"]',
        '    for position, message in enumerate(\n'
        '        st.session_state.messages\n'
        '    ):\n'
        '        role = message["role"]'
    )

    app = replace_exact(
        app,
        'key="cl_user_message_" + uuid4().hex',
        'key=f"cl_user_message_{position}"'
    )

    app = replace_exact(
        app,
        '        st.error(result["answer"])\n'
        '        return',
        '        st.error(result["answer"])\n'
        '        st.caption(\n'
        '            "잠시 후 다시 검색하거나 "\n'
        '            "문화생활 둘러보기를 이용해주세요."\n'
        '        )\n'
        '        return'
    )

    app = replace_exact(
        app,
        '        st.warning(result["answer"])\n'
        '        return',
        '        st.warning(result["answer"])\n'
        '        st.caption(\n'
        '            "원하는 지역, 날짜, 행사 종류를 "\n'
        '            "조금 더 구체적으로 알려주세요."\n'
        '        )\n'
        '        return'
    )

    app = replace_exact(
        app,
        '        st.info(result["answer"])\n'
        '        return',
        '        st.info(result["answer"])\n'
        '        st.caption(\n'
        '            "검색 기간이나 지역, 예산을 "\n'
        '            "변경해서 다시 찾아보세요."\n'
        '        )\n'
        '        return'
    )

    verify_unchanged_functions(
        original[APP],
        app,
        {"render_chat", "render_response"}
    )

    explore = replace_function(
        original[EXPLORE],
        "render_filters",
        FILTER_FUNCTION
    )

    explore = replace_exact(
        explore,
        "    render_filters(facets)\n",
        "    if not render_filters(facets):\n"
        "        return\n"
    )

    verify_unchanged_functions(
        original[EXPLORE],
        explore,
        {"render_filters", "render_explore"}
    )

    images = replace_exact(
        original[IMAGES],
        "    if not events:\n"
        "        return",
        "    if not events:\n"
        "        st.caption(\n"
        '            "지금 표시할 추천 행사가 없어요. "\n'
        '            "검색창이나 둘러보기를 이용해주세요."\n'
        "        )\n"
        "        return"
    )

    verify_unchanged_functions(
        original[IMAGES],
        images,
        {"render_featured_events"}
    )

    updated = {
        APP: app,
        EXPLORE: explore,
        IMAGES: images,
        CSS: original[CSS] + "\n" + EXTENSION
    }

    for path, source in updated.items():
        if path.suffix == ".py":
            compile(source, str(path), "exec")
        else:
            assert source.count("{") == source.count("}")

    backup = (
        ROOT / "data/backups/ui"
        / datetime.now().strftime(
            "final_ux_%Y%m%d_%H%M%S_%f"
        )
    )

    backup.mkdir(parents=True)

    for path in TARGETS:
        destination = backup / path.relative_to(ROOT)

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        shutil.copy2(path, destination)

    try:
        for path, source in updated.items():
            save(path, source)

    except Exception:
        for path in TARGETS:
            shutil.copy2(
                backup / path.relative_to(ROOT),
                path
            )
        raise

    print("[PASS] Original UI sources backed up")
    print("BACKUP:", backup)
    print("[PASS] Stable chat component keys")
    print("[PASS] Search error recovery guidance")
    print("[PASS] Applied filter restoration")
    print("[PASS] Invalid date result isolation")
    print("[PASS] Featured empty state")
    print("[PASS] Responsive and keyboard focus rules")
    print("[PASS] Existing backend functions preserved")


if __name__ == "__main__":
    main()
