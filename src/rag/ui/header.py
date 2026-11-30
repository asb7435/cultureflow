import streamlit as st

from session_auth import (
    current_user,
    logout
)


def open_login():
    st.session_state.auth_mode = "login"
    st.session_state.page = "login"


def open_signup():
    st.session_state.auth_mode = "signup"
    st.session_state.page = "login"


def render_header(new_chat, *, allow_auth=True, allow_signup=True):
    with st.container(
        key="cl_header",
        horizontal=True,
        horizontal_alignment="right",
        vertical_alignment="center",
        gap="small"
    ):
        st.button(
            "새 채팅",
            icon=":material/add:",
            key="new_chat",
            width=110,
            on_click=new_chat
        )

        if not allow_auth:
            return

        if current_user():
            st.button(
                "로그아웃",
                icon=":material/logout:",
                key="logout_button",
                width=110,
                on_click=logout
            )

        else:
            if allow_signup:
                st.button(
                    "회원가입",
                    key="signup_page",
                    width=105,
                    on_click=open_signup,
                )

            st.button(
                "로그인",
                icon=":material/person:",
                key="login_page",
                type="primary",
                width=100,
                on_click=open_login
            )
