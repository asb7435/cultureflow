import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

AUTH = ROOT / "src/rag/ui/auth.py"
SIDEBAR = ROOT / "src/rag/ui/sidebar.py"
APP = ROOT / "src/rag/streamlit_app.py"

AUTH_LAYOUT = '''
def render_auth():
    if current_user():
        go_home()
        st.rerun()

    with st.container(key="cl_auth"):

        st.html(
            """
            <div class="cl-auth-heading">
                <div class="cl-auth-logo">✦</div>
                <h1>컬처링크</h1>
                <p>당신의 취향에 맞는 문화생활</p>
            </div>
            """
        )

        if st.session_state.auth_notice:
            st.info(
                st.session_state.auth_notice
            )

            st.session_state.auth_notice = None

        if st.session_state.auth_mode == "signup":
            render_signup()

        else:
            render_login()

        st.button(
            "홈으로 돌아가기",
            icon=":material/arrow_back:",
            key="auth_home",
            width="stretch",
            on_click=go_home
        )

        st.caption(
            "계정에 연결된 채팅 이력과 "
            "즐겨찾기를 이용할 수 있습니다."
        )
'''

NAVIGATION = '''
def render_navigation():
    page = st.session_state.page

    items = (
        (
            "AI 문화생활 추천",
            ":material/home:",
            "home",
            "chat"
        ),
        (
            "문화생활 둘러보기",
            ":material/explore:",
            "explore",
            "explore"
        ),
        (
            "나의 즐겨찾기",
            ":material/bookmark_border:",
            "saved",
            "saved"
        )
    )

    for label, icon, key, target in items:

        st.button(
            label,
            icon=icon,
            key=key,
            type=(
                "primary"
                if page == target
                else "secondary"
            ),
            width="stretch",
            on_click=navigate,
            args=(target,)
        )
'''


def replace_function(
    source,
    name,
    replacement
):
    matches = [
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef)
        and node.name == name
    ]

    assert len(matches) == 1, name

    node = matches[0]

    lines = source.splitlines(
        keepends=True
    )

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


def verify_preservation(
    old,
    new,
    changed
):
    before = function_map(old)
    after = function_map(new)

    assert set(before) == set(after)

    for name in before:
        if name not in changed:
            assert before[name] == after[name], name


def replace_exact(source, old, new):
    assert source.count(old) == 1, old
    return source.replace(old, new, 1)


def main():
    original = {
        path: path.read_text(encoding="utf-8")
        for path in (AUTH, SIDEBAR, APP)
    }

    auth = replace_function(
        original[AUTH],
        "render_auth",
        AUTH_LAYOUT
    )

    verify_preservation(
        original[AUTH],
        auth,
        {"render_auth"}
    )

    sidebar = replace_function(
        original[SIDEBAR],
        "render_navigation",
        NAVIGATION
    )

    verify_preservation(
        original[SIDEBAR],
        sidebar,
        {"render_navigation"}
    )

    app = replace_exact(
        original[APP],
        "from ui.auth import render_auth",
        "from ui.auth import render_auth\n"
        "from ui.explore import render_explore"
    )

    app = replace_exact(
        app,
        '    elif page == "saved":',
        '    elif page == "explore":\n'
        '        with st.container(key="cl_explore"):\n'
        '            render_explore(render_event)\n\n'
        '    elif page == "saved":'
    )

    # Recommendation cards are shared with browse results.
    # Use different labels for their respective contexts.

    marker = '    event_key = source["event_key"]\n'

    app = replace_exact(
        app,
        marker,
        marker
        + '''
    card_label = (
        "EXPLORE"
        if widget_scope.startswith("explore_")
        else "SAVED"
        if widget_scope == "saved_page"
        else "RECOMMENDATION"
    )
'''
    )

    app = replace_exact(
        app,
        "f'RECOMMENDATION {rank:02d}'",
        "f'{card_label} {rank:02d}'"
    )

    verify_preservation(
        original[APP],
        app,
        {"main", "render_event_without_tracking"}
    )

    updated = {
        AUTH: auth,
        SIDEBAR: sidebar,
        APP: app
    }

    for path, source in updated.items():
        compile(source, str(path), "exec")

    try:
        for path, source in updated.items():
            temporary = path.with_suffix(
                ".py.tmp"
            )

            temporary.write_text(
                source,
                encoding="utf-8"
            )

            temporary.chmod(0o644)
            temporary.replace(path)

    except Exception:
        for path, source in original.items():
            path.write_text(
                source,
                encoding="utf-8"
            )
        raise

    print("[PASS] Existing authentication logic preserved")
    print("[PASS] Existing navigation keys preserved")
    print("[PASS] Explore page routing registered")
    print("[PASS] Context-aware event card labels")


if __name__ == "__main__":
    main()
