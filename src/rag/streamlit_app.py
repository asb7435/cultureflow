import logging
import os
import sys

from pathlib import Path
from uuid import uuid4

MODULE_DIR = str(
    Path(__file__).resolve().parent
)

if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

import streamlit as st

import inspect

from activity_tracking import (
    record_search_result,
    render_activity_controls
)


from favorite_persistence import (
    refresh_saved_events,
    change_favorite,
    render_favorite_notice
)


from chat_persistence import (
    initialize_chat_storage,
    refresh_chat_history,
    persist_turn,
    restore_conversation,
    start_new_conversation,
    render_chat_notice
)


from session_auth import (
    initialize_auth,
    establish_demo_session,
    validate_session,
    current_user_id
)


from ui.sidebar import render_sidebar as sidebar_ui
from ui.brand import BRAND_ICON
from ui.header import render_header
from ui.home import render_home as home_ui
from ui.auth import render_auth
from ui.explore import render_explore


from rag_chain import RagChain
from context_builder import ContextBuilder

from image_components import (
    render_poster,
    render_featured_events,
    load_event_images
)



LOGGER = logging.getLogger(__name__)

BRAND = "컬처링크"

DEMO_MODE = (
    os.getenv("CULTURELINK_DEMO_MODE", "0")
    == "1"
)
GUEST_ONLY = os.getenv("CULTURELINK_GUEST_ONLY", "0") == "1"
DEMO_LOGIN = os.getenv("CULTURELINK_DEMO_LOGIN", "0") == "1"

MAX_HISTORY = 20

QUICK_PROMPTS = (
    ("🎨", "전시·미술",
     "서울에서 볼 만한 미술 전시 추천해줘"),

    ("🎵", "공연·음악",
     "서울에서 즐길 수 있는 음악 문화행사 추천해줘"),

    ("🎟️", "무료 행사",
     "서울 무료 문화행사 추천해줘"),

    ("📅", "주말 추천",
     "이번 주말 문화행사 추천해줘"),

    ("🌿", "가족 나들이",
     "가족과 함께 즐길 만한 문화행사 추천해줘"),

    ("✨", "AI·미디어아트",
     "AI 기술과 예술이 결합된 전시 추천해줘")
)


st.set_page_config(
    page_title="컬처링크 | Culture Link",
    page_icon=BRAND_ICON,
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==========================================
# 1. Design System
# ==========================================




# ==========================================
# 2. Session Management
# ==========================================

def initialize_session():

    defaults = {
        "messages": [],
        "archives": [],
        "saved_events": {},
        "top_k": 3,
        "user_id": None,
        "page": "chat"
    }

    for key, value in defaults.items():

        if key not in st.session_state:
            st.session_state[key] = value


def guest_new_chat():

    messages = st.session_state.messages

    if messages:

        st.session_state.archives.insert(
            0,
            {
                "id": uuid4().hex,
                "title": messages[0]["content"][:35],
                "messages": list(messages)
            }
        )

        st.session_state.archives = (
            st.session_state.archives[:20]
        )

    st.session_state.messages = []
    st.session_state.page = "chat"


def change_user():

    st.session_state.messages = []
    st.session_state.archives = []
    st.session_state.saved_events = {}
    st.session_state.page = "chat"


def guest_open_archive(archive_id):

    for archive in st.session_state.archives:

        if archive["id"] == archive_id:

            st.session_state.messages = list(
                archive["messages"]
            )

            st.session_state.page = "chat"
            return


# ==========================================
# 3. Sidebar
# ==========================================

def render_sidebar():

    sidebar_ui(
        DEMO_MODE,
        open_archive,
        change_user
    )


# ==========================================
# 4. Home Screen
# ==========================================

def render_home():

    return home_ui()


# ==========================================
# 5. Event Cards
# ==========================================

def guest_toggle_saved(source):

    key = source["event_key"]

    saved = st.session_state.saved_events

    if key in saved:

        del saved[key]

    else:

        saved[key] = dict(source)


def render_event_without_tracking(
    source,
    reason,
    rank,
    widget_scope
):
    event_key = source["event_key"]

    card_label = (
        "EXPLORE"
        if widget_scope.startswith("explore_")
        else "SAVED"
        if widget_scope == "saved_page"
        else "RECOMMENDATION"
    )

    with st.container(
        key=f"cl_event_{widget_scope}_{event_key}",
        border=True
    ):
        st.html(
            f'<div class="event-kicker">'
            f'{card_label} {rank:02d}'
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


# ==========================================
# 6. Assistant Response
# ==========================================

def render_response(
    result,
    widget_scope
):

    status = result["status"]

    if status == "ERROR":

        st.error(result["answer"])
        st.caption(
            "잠시 후 다시 검색하거나 "
            "문화생활 둘러보기를 이용해주세요."
        )
        return

    if status == "CLARIFICATION_REQUIRED":

        st.warning(result["answer"])
        st.caption(
            "원하는 지역, 날짜, 행사 종류를 "
            "조금 더 구체적으로 알려주세요."
        )
        return

    if status == "EMPTY":

        st.info(result["answer"])
        st.caption(
            "검색 기간이나 지역, 예산을 "
            "변경해서 다시 찾아보세요."
        )
        return

    if status != "SUCCESS":

        st.error("응답을 처리하지 못했습니다.")
        return

    sources = [
        dict(item)
        for item in result["sources"]
    ]

    images = load_event_images(
        tuple(sorted(
            source["event_key"]
            for source in sources
        ))
    )

    for source in sources:

        source["image_url"] = images.get(
            source["event_key"]
        )

    st.write(
        f"검색 조건에 맞는 문화행사 "
        f"{len(sources)}건을 찾았어요."
    )

    if result.get("retrieval_mode") == (
        "STRUCTURED_FALLBACK"
    ):

        st.warning(
            "현재 의미 검색을 사용할 수 없어 "
            "검색 조건을 기준으로 안내합니다."
        )

    if result.get("personalization_mode") == (
        "FEATURE_FALLBACK"
    ):

        st.caption(
            "개인화 정보 없이 추천한 결과입니다."
        )

    reasons = {
        item["citation_id"]: item
        for item in result.get(
            "validated_reasons", []
        )
    }

    for rank, source in enumerate(
        sources,
        start=1
    ):

        render_event(
            source,
            reasons.get(source["citation_id"]),
            rank,
            widget_scope
        )

    st.caption(
        "방문 전 실제 운영 일정과 관람료는 "
        "공식 안내에서 확인해주세요."
    )

    with st.expander("추천 처리 정보"):

        left, middle, right = st.columns(3)

        left.metric(
            "검색 후보",
            result.get("candidate_count", 0)
        )

        middle.metric(
            "추천 행사",
            len(sources)
        )

        right.metric(
            "응답 시간",
            f'{result.get("duration_ms", 0)/1000:.2f}초'
        )

        st.caption(
            "검색 조건"
        )

        st.json(
            result.get("filters", {})
        )

        if DEMO_MODE:

            st.json({
                key: result.get(key)
                for key in (
                    "retrieval_mode",
                    "personalization_mode",
                    "generation_mode",
                    "validation_status"
                )
            })


# ==========================================
# 7. Backend
# ==========================================

def generate_answer(question):

    try:

        chain = RagChain()

        return chain.answer(
            question,
            user_id=current_user_id(),
            top_k=st.session_state.top_k
        )

    except Exception as error:

        LOGGER.error(
            "RAG request failed: %s",
            type(error).__name__
        )

        return {
            "status": "ERROR",
            "answer": (
                "문화행사를 검색하는 중 "
                "일시적인 문제가 발생했습니다."
            ),
            "sources": [],
            "validated_reasons": []
        }


def submit_question(question):

    if not question or not question.strip():
        return

    question = question.strip()

    st.session_state.messages.append({
        "role": "user",
        "content": question
    })

    with st.spinner(
        "취향에 맞는 문화생활을 찾고 있어요..."
    ):

        result = request_answer(question)

    st.session_state.messages.append({
        "role": "assistant",
        "id": uuid4().hex,
        "result": result
    })

    st.session_state.messages = (
        st.session_state.messages[-MAX_HISTORY:]
    )

    st.rerun()


# ==========================================
# 8. Chat and Saved Events
# ==========================================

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

    for position, message in enumerate(
        st.session_state.messages
    ):
        role = message["role"]

        if role == "user":
            with st.container(
                key=f"cl_user_message_{position}"
            ):
                with st.chat_message(
                    "user",
                    avatar=":material/person:"
                ):
                    st.text(message["content"])

        else:
            with st.container(
                key=f"cl_assistant_message_{position}"
            ):
                with st.chat_message("assistant"):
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


# ==========================================
# 9. Main
# ==========================================



def new_chat():

    if current_user_id() is None:

        guest_new_chat()

    elif validate_session():

        start_new_conversation()


def open_archive(archive_id):

    if current_user_id() is None:

        guest_open_archive(archive_id)

    else:

        restore_conversation(archive_id)


def request_answer_without_tracking(question):

    response = generate_answer(question)

    persist_turn(question, response)

    return response



def toggle_saved(source):

    if current_user_id() is None:

        return guest_toggle_saved(source)

    return change_favorite(source)



def request_answer(question):

    response = request_answer_without_tracking(
        question
    )

    record_search_result(response)

    return response


def render_event(*args, **kwargs):

    result = render_event_without_tracking(
        *args,
        **kwargs
    )

    bound = inspect.signature(
        render_event_without_tracking
    ).bind(*args, **kwargs)

    bound.apply_defaults()

    source = bound.arguments["source"]

    widget_scope = bound.arguments["widget_scope"]

    render_activity_controls(
        source,
        widget_scope
    )

    return result


def main():

    initialize_session()

    initialize_auth()

    if st.query_params.get("reset_token"):
        st.session_state.page = "login"

    validate_session()

    initialize_chat_storage()

    refresh_chat_history()

    refresh_saved_events()

    render_sidebar()

    if GUEST_ONLY and not DEMO_LOGIN:
        render_header(new_chat, allow_auth=False)
    else:
        render_header(new_chat)

    render_chat_notice()

    render_favorite_notice()

    page = st.session_state.page
    if page != "chat" or st.session_state.messages:
        st.session_state.pop("featured_visit", None)

    if page == "login" and DEMO_LOGIN:
        st.subheader("데모 로그인")
        st.caption("개인정보 입력 없이 이 브라우저에서 컬처링크를 체험하세요.")
        st.button(
            "데모 계정으로 시작",
            key="demo_login",
            type="primary",
            on_click=establish_demo_session,
        )

    elif page == "login" and not GUEST_ONLY:

        render_auth()

    elif page == "explore":
        with st.container(key="cl_explore"):
            render_explore(render_event)

    elif page == "saved":

        with st.container(key="cl_chat"):

            render_saved()

    elif not st.session_state.messages:

        with st.container(key="cl_home"):

            render_chat()

    else:

        with st.container(key="cl_chat"):

            render_chat()



def load_styles():

    css_path = (
        Path(__file__).resolve().parents[2]
        / "assets"
        / "style.css"
    )

    css = css_path.read_text(
        encoding="utf-8"
    )

    st.markdown(
        "<style>" + css + "</style>",
        unsafe_allow_html=True
    )


if __name__ == "__main__":

    load_styles()
    main()
