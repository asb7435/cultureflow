import html

import streamlit as st

from session_auth import current_user
from ui.chat_management import render_chat_management


def navigate(page):
    st.session_state.page = page


def render_brand():
    st.html(
        """
        <div class="cl-sidebar-brand">
            <div class="cl-sidebar-logo">
                <svg viewBox="0 0 48 48"
                     fill="none"
                     aria-hidden="true">
                    <g stroke="currentColor"
                       stroke-width="4.5"
                       stroke-linecap="round">
                        <rect x="4" y="12"
                              width="25" height="15"
                              rx="7.5"
                              transform="rotate(-40 16 20)"/>
                        <rect x="19" y="21"
                              width="25" height="15"
                              rx="7.5"
                              transform="rotate(-40 31 29)"/>
                    </g>
                </svg>
            </div>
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


def render_history(open_archive):
    st.html(
        '<div class="cl-sidebar-section">'
        '최근 채팅'
        '</div>'
    )

    archives = st.session_state.archives

    with st.container(
        height=300,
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
    change_user
):
    with st.sidebar:
        with st.container(
            key="cl_sidebar_top"
        ):
            render_brand()
            render_navigation()
            st.divider()

        render_history(open_archive)

        with st.container(
            key="cl_sidebar_bottom"
        ):
            render_settings()
            st.divider()
            render_profile()
