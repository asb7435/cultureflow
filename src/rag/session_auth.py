import time
import logging

import streamlit as st

from secure_auth_service import SecureAuthService


LOGGER = logging.getLogger(__name__)

IDLE_TIMEOUT_SECONDS = 30 * 60

ABSOLUTE_TIMEOUT_SECONDS = 8 * 60 * 60


def initialize_auth():

    defaults = {
        "auth_user": None,
        "auth_started_at": None,
        "auth_last_activity": None,
        "auth_notice": None,
        "auth_mode": "login",
        "auth_reset_widgets": False
    }

    for key, value in defaults.items():

        if key not in st.session_state:

            st.session_state[key] = value

    # 위젯 생성 전에만 설정값을 초기화한다.
    if st.session_state.auth_reset_widgets:

        st.session_state.top_k = 3

        st.session_state.auth_reset_widgets = False


def clear_user_data():

    # 위젯에 연결되지 않은 사용자 데이터만
    # 즉시 초기화한다.

    defaults = {
        "messages": [],
        "archives": [],
        "saved_events": {},
        "user_id": None,
        "conversation_id": None
    }

    for key, value in defaults.items():

        st.session_state[key] = value

    # 위젯 초기화는 다음 실행으로 연기한다.
    st.session_state.auth_reset_widgets = True


def establish_session(user):

    clear_user_data()

    now = time.monotonic()

    st.session_state.auth_user = {
        "user_id": int(user["user_id"]),
        "user_name": user["user_name"]
    }

    st.session_state.auth_started_at = now

    st.session_state.auth_last_activity = now

    st.session_state.auth_notice = None

    st.session_state.page = "chat"


def establish_demo_session():
    establish_session({"user_id": 0, "user_name": "데모 사용자"})
    st.session_state.auth_user["demo"] = True


def logout(notice=None):

    clear_user_data()

    st.session_state.auth_user = None

    st.session_state.auth_started_at = None

    st.session_state.auth_last_activity = None

    st.session_state.auth_mode = "login"

    st.session_state.auth_notice = notice

    st.session_state.page = "chat"


def current_user():

    return st.session_state.get(
        "auth_user"
    )


def current_user_id():

    user = current_user()

    if user is None or user.get("demo"):

        return None

    return user["user_id"]


def validate_session():

    user = current_user()

    if user is None:

        return False

    now = time.monotonic()

    started = st.session_state.auth_started_at

    last_activity = (
        st.session_state.auth_last_activity
    )

    if (
        started is None
        or last_activity is None
        or now - started >= ABSOLUTE_TIMEOUT_SECONDS
        or now - last_activity >= IDLE_TIMEOUT_SECONDS
    ):

        logout(
            "로그인 시간이 만료되었습니다. "
            "다시 로그인해주세요."
        )

        return False

    if user.get("demo"):
        st.session_state.auth_last_activity = now
        return True

    try:

        verified = SecureAuthService().get_user(
            user["user_id"]
        )

    except Exception as error:

        LOGGER.warning(
            "Session verification failed: %s",
            type(error).__name__
        )

        logout(
            "인증 상태를 확인할 수 없습니다. "
            "다시 로그인해주세요."
        )

        return False

    if not verified:

        logout(
            "사용할 수 없는 계정입니다."
        )

        return False

    st.session_state.auth_user = {
        "user_id": verified["user_id"],
        "user_name": verified["user_name"]
    }

    st.session_state.auth_last_activity = now

    return True
