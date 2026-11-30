import ast

from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]

APP = ROOT / "src/rag/streamlit_app.py"

IMAGES = ROOT / "src/rag/image_components.py"


EVENT_CARD = '''
def render_event_without_tracking(
    source,
    reason,
    rank,
    widget_scope
):
    event_key = source["event_key"]

    with st.container(
        key=f"cl_event_{widget_scope}_{event_key}",
        border=True
    ):
        st.html(
            f'<div class="event-kicker">'
            f'RECOMMENDATION {rank:02d}'
            f'</div>'
        )

        poster_column, info_column = st.columns(
            [1, 2.1],
            gap="medium"
        )

        with poster_column:
            render_poster(source)

        with info_column:
            category = (
                source.get("category")
                or "문화행사"
            )

            st.caption(category)

            st.text(
                source["title"]
            )

            st.caption("지역 및 장소")

            district = (
                source.get("district")
                or "지역 확인 필요"
            )

            venue = (
                source.get("venue")
                or "장소 확인 필요"
            )

            st.text(f"{district} · {venue}")

            st.caption("행사 기간")

            start = source.get("start_date")
            end = source.get("end_date")

            st.text(
                f"{start} ~ {end}"
                if start and end
                else "일정 확인 필요"
            )

            st.caption("관람료")

            st.text(
                source.get("price")
                or "공식 안내 확인"
            )

            if reason:
                st.caption("AI 추천 이유")

                st.text(
                    reason["reason_text"]
                )

        saved = (
            event_key
            in st.session_state.saved_events
        )

        left, right = st.columns(2)

        with left:
            url = (
                ContextBuilder.safe_url(
                    source.get("official_url")
                )
                or ContextBuilder.safe_url(
                    source.get("source_url")
                )
            )

            if url:
                st.link_button(
                    "공식 안내 보기 ↗",
                    url,
                    width="stretch",
                    type="primary"
                )

            else:
                st.caption(
                    "공식 안내 링크가 없습니다."
                )

        with right:
            st.button(
                "♥ 저장됨" if saved
                else "♡ 행사 저장",
                key=f"{widget_scope}_{event_key}",
                width="stretch",
                on_click=toggle_saved,
                args=(source,)
            )

        as_of_date = source.get(
            "as_of_date"
        )

        if as_of_date:
            st.caption(
                f"데이터 기준일: {as_of_date}"
            )
'''


CHAT = '''
def render_chat():
    if not st.session_state.messages:
        question = render_home()

        if question:
            submit_question(question)

        return

    st.html(
        '<div class="cl-chat-heading">'
        '<h2>AI 문화생활 추천</h2>'
        '<p>당신의 취향에 맞는 문화생활</p>'
        '</div>'
    )

    for message in st.session_state.messages:
        role = message["role"]

        if role == "user":
            with st.container(
                key="cl_user_message_" + uuid4().hex
            ):
                with st.chat_message(
                    "user",
                    avatar=":material/person:"
                ):
                    st.text(message["content"])

        else:
            with st.chat_message(
                "assistant",
                avatar=":material/auto_awesome:"
            ):
                st.caption("컬처링크")

                render_response(
                    message["result"],
                    message["id"]
                )

    question = st.chat_input(
        "다른 문화생활도 찾아볼까요?",
        max_chars=2000,
        key="chat_question"
    )

    if question:
        submit_question(question)
'''


SAVED = '''
def render_saved():
    st.html(
        '<div class="cl-chat-heading">'
        '<h2>나의 즐겨찾기</h2>'
        '<p>관심 있는 문화생활을 모아보세요.</p>'
        '</div>'
    )

    events = list(
        st.session_state.saved_events.values()
    )

    if not events:
        st.info(
            "아직 저장한 문화행사가 없어요. "
            "추천 결과에서 관심 있는 행사를 저장해 보세요."
        )

        return

    st.caption(f"저장한 행사 {len(events)}개")

    for rank, source in enumerate(
        events,
        start=1
    ):
        render_event(
            source,
            None,
            rank,
            "saved_page"
        )

    if current_user_id() is None:
        st.caption(
            "게스트의 저장 목록은 현재 "
            "브라우저 세션에서만 유지됩니다."
        )

    else:
        st.caption(
            "저장 목록은 로그인 계정에 연결됩니다."
        )
'''


def replace_function(source, name, replacement):
    tree = ast.parse(source)

    matches = [
        node for node in tree.body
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


def replace_exact(source, old, new):
    assert source.count(old) == 1, old

    return source.replace(old, new, 1)


def function_map(source):
    return {
        node.name: ast.dump(node)
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef)
    }


def write_atomic(path, source):
    compile(source, str(path), "exec")

    temporary = path.with_suffix(
        ".py.tmp"
    )

    temporary.write_text(
        source,
        encoding="utf-8"
    )

    temporary.chmod(0o644)
    temporary.replace(path)


def main():
    original = APP.read_text(
        encoding="utf-8"
    )

    source = original

    for name, replacement in (
        (
            "render_event_without_tracking",
            EVENT_CARD
        ),
        ("render_chat", CHAT),
        ("render_saved", SAVED)
    ):
        source = replace_function(
            source,
            name,
            replacement
        )

    source = replace_exact(
        source,
        'f"검색 조건에 맞는 문화행사 "',
        'f"검색 조건에 맞는 문화행사 "'
    )

    source = replace_exact(
        source,
        '"취향에 맞는 문화행사를 찾고 있어요..."',
        '"취향에 맞는 문화생활을 찾고 있어요..."'
    )

    changed = {
        "render_event_without_tracking",
        "render_chat",
        "render_saved",
        "submit_question"
    }

    before = function_map(original)
    after = function_map(source)

    assert set(before) == set(after)

    for name in before:
        if name not in changed:
            assert before[name] == after[name], name

    print("[PASS] Backend functions preserved")

    images_original = IMAGES.read_text(
        encoding="utf-8"
    )

    images = replace_exact(
        images_original,
        '"지금 서울에서 만나는 문화"',
        '"지금 즐길 수 있는 문화생활"'
    )

    old_map = function_map(images_original)
    new_map = function_map(images)

    for name in old_map:
        if name != "render_featured_events":
            assert old_map[name] == new_map[name]

    print("[PASS] Image security logic preserved")

    compile(source, str(APP), "exec")
    compile(images, str(IMAGES), "exec")

    write_atomic(APP, source)
    write_atomic(IMAGES, images)

    print("[PASS] Chat UI upgraded")
    print("[PASS] Event cards upgraded")
    print("[PASS] Favorite storage notice corrected")


if __name__ == "__main__":
    main()
