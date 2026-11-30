import html
from base64 import b64encode

import streamlit as st

from ui.brand import BRAND_MARK

from session_auth import current_user
from ui.chat_management import render_chat_management


SIDEBAR_ICON = b64encode(BRAND_MARK.encode("utf-8")).decode("ascii")


def navigate(page):
    st.session_state.page = page


def open_signup():
    st.session_state.auth_mode = "signup"
    navigate("login")


def render_brand():
    st.html(
        f"""
        <div class="cl-sidebar-brand">
            <img class="cl-sidebar-logo" width="40" height="40" alt=""
                 src="data:image/svg+xml;base64,{SIDEBAR_ICON}">
            <div>
                <div class="sidebar-brand">
                    컬처링크
                </div>
                <div class="sidebar-en">
                    CULTURELINK
                </div>
            </div>
        </div>
        """
    )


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


def render_history(open_archive, height):
    st.html(
        '<div class="cl-sidebar-section">'
        '최근 채팅'
        '</div>'
    )

    archives = st.session_state.archives

    with st.container(
        height=height,
        border=False,
        key="cl_sidebar_history"
    ):
        if not archives:
            st.caption(
                "아직 저장된 채팅이 없어요."
            )

        for archive in archives:
            st.button(
                archive["title"] or "제목 없는 채팅",
                icon=":material/chat_bubble_outline:",
                key="archive_" + archive["id"],
                width="stretch",
                on_click=open_archive,
                args=(archive["id"],)
            )

    render_chat_management()


def render_profile():
    user = current_user()

    name = (
        str(user.get("user_name") or "회원")
        if user
        else "게스트"
    )

    description = (
        "로그인 상태"
        if user
        else "일반 사용자"
    )

    initial = html.escape(name[:1])
    safe_name = html.escape(name)

    st.html(
        f"""
        <div class="cl-profile">
            <div class="cl-profile-avatar">
                {initial}
            </div>
            <div class="cl-profile-info">
                <strong>{safe_name}</strong>
                <small>{description}</small>
            </div>
        </div>
        """
    )


def render_settings():
    with st.expander(
        "설정",
        icon=":material/settings:"
    ):
        st.slider(
            "추천 행사 수",
            min_value=1,
            max_value=5,
            key="top_k"
        )

    with st.expander(
        "서비스 소개",
        icon=":material/info:"
    ):
        st.write(
            "당신의 취향에 맞는 문화생활을 "
            "추천하는 AI 서비스입니다."
        )

        st.caption(
            "서울 열린데이터광장을 기반으로 제작한 "
            "독립 포트폴리오 서비스입니다."
        )


def render_sidebar(
    demo_mode,
    open_archive,
    change_user,
    *,
    allow_signup=False,
):
    show_signup = allow_signup and not current_user()
    with st.sidebar:
        with st.container(
            key="cl_sidebar_top"
        ):
            render_brand()
            if show_signup:
                st.button(
                    "회원가입",
                    icon=":material/person_add:",
                    key="signup_page",
                    width="stretch",
                    on_click=open_signup,
                )
            render_navigation()
            st.divider()

        render_history(open_archive, height=210 if show_signup else 260)

        with st.container(
            key="cl_sidebar_bottom"
        ):
            render_settings()
            st.divider()
            render_profile()
