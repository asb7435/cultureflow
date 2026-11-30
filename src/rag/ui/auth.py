import logging

import streamlit as st

from ui.brand import BRAND_MARK
from auth_service import AuthError, MIN_BIRTH_DATE, latest_birth_date
from secure_auth_service import SecureAuthService

from session_auth import (
    establish_session,
    current_user
)


LOGGER = logging.getLogger(__name__)


ERROR_MESSAGES = {
    "INVALID_EMAIL":
        "올바른 이메일 형식을 입력해주세요.",

    "INVALID_NAME":
        "이름은 2~30자로 입력해주세요.",

    "INVALID_BIRTH_DATE":
        "생년월일을 선택해주세요. 미래 날짜는 사용할 수 없어요.",

    "INVALID_PASSWORD":
        "비밀번호는 8~20자로 입력해주세요.",

    "EMAIL_ALREADY_REGISTERED":
        "가입할 수 없는 이메일입니다.",

    "INVALID_CREDENTIALS":
        "로그인할 수 없습니다. "
        "입력 정보를 확인하거나 잠시 후 다시 시도해주세요.",

    "INVALID_RESET_TOKEN":
        "비밀번호 재설정 링크가 만료되었거나 이미 사용되었습니다.",

    "PASSWORD_RESET_NOT_CONFIGURED":
        "비밀번호 찾기 이메일 설정이 아직 완료되지 않았습니다."
}


def set_mode(mode):

    st.session_state.auth_mode = mode


def go_home():

    st.session_state.page = "chat"


def submit_login():
    email = st.session_state.get("login_email", "")
    password = st.session_state.get("login_password", "")
    st.session_state.login_password = ""

    try:
        user = SecureAuthService().login(email, password)
    except AuthError as error:
        st.session_state.auth_login_error = ERROR_MESSAGES.get(
            str(error), "로그인할 수 없습니다."
        )
    except Exception as error:
        LOGGER.warning("Login failed: %s", type(error).__name__)
        st.session_state.auth_login_error = "인증 서비스에 일시적인 문제가 발생했습니다."
    else:
        establish_session(user)


def render_login():

    st.subheader("로그인")

    pending_email = st.session_state.pop("auth_login_email", None)
    if pending_email is not None:
        st.session_state.login_email = pending_email

    error_message = st.session_state.pop("auth_login_error", None)
    if error_message:
        st.error(error_message)

    st.caption(
        "나만의 문화생활을 이어가세요."
    )

    with st.form("culturelink_login"):

        st.text_input(
            "이메일",
            placeholder="name@example.com",
            max_chars=254,
            key="login_email"
        )

        st.text_input(
            "비밀번호",
            type="password",
            max_chars=128,
            key="login_password"
        )

        st.form_submit_button(
            "로그인",
            type="primary",
            width="stretch",
            on_click=submit_login,
        )

    st.button(
        "비밀번호를 잊으셨나요?",
        key="show_password_reset",
        type="tertiary",
        on_click=set_mode,
        args=("password_reset_request",)
    )

    st.button(
        "아직 계정이 없으신가요? 회원가입",
        key="show_signup",
        type="tertiary",
        on_click=set_mode,
        args=("signup",)
    )


def render_signup():

    st.subheader("회원가입")

    st.caption(
        "컬처링크에서 새로운 문화생활을 시작하세요."
    )

    with st.form(
        "culturelink_signup",
        clear_on_submit=True
    ):

        name = st.text_input(
            "이름",
            max_chars=30,
            key="signup_name"
        )

        birth_date = st.date_input(
            "생년월일",
            value=None,
            min_value=MIN_BIRTH_DATE,
            max_value=latest_birth_date(),
            format="YYYY-MM-DD",
            key="signup_birth_date",
        )

        email = st.text_input(
            "이메일",
            max_chars=254,
            key="signup_email"
        )

        password = st.text_input(
            "비밀번호",
            type="password",
            max_chars=128,
            key="signup_password"
        )

        confirmation = st.text_input(
            "비밀번호 확인",
            type="password",
            max_chars=128,
            key="signup_confirmation"
        )

        st.caption(
            "입력한 정보는 컬처링크 계정 생성과 관리에 사용됩니다. "
            "비밀번호는 8~20자로 입력해주세요."
        )

        submitted = st.form_submit_button(
            "회원가입",
            type="primary",
            width="stretch"
        )

    if submitted:

        if password != confirmation:

            st.error(
                "비밀번호가 일치하지 않습니다."
            )

        else:

            try:

                if birth_date is None:
                    raise AuthError("INVALID_BIRTH_DATE")

                account = SecureAuthService().register(
                    name,
                    email,
                    password,
                    birth_date=birth_date,
                )

            except AuthError as error:

                st.error(
                    ERROR_MESSAGES.get(
                        str(error),
                        "회원가입할 수 없습니다."
                    )
                )

            except Exception as error:

                LOGGER.warning(
                    "Signup failed: %s",
                    type(error).__name__
                )

                st.error(
                    "회원가입 서비스에 문제가 발생했습니다."
                )

            else:

                st.session_state.auth_login_email = account["email"]
                st.session_state.auth_mode = (
                    "login"
                )

                st.session_state.auth_notice = (
                    "회원가입이 완료되었습니다. "
                    "로그인해주세요."
                )

                st.rerun()

    st.button(
        "이미 계정이 있으신가요? 로그인",
        key="show_login",
        type="tertiary",
        on_click=set_mode,
        args=("login",)
    )


def submit_password_reset_request():
    try:
        SecureAuthService().request_password_reset(
            st.session_state.get("password_reset_email", "")
        )
    except AuthError as error:
        st.session_state.password_reset_request_error = ERROR_MESSAGES.get(
            str(error), "요청을 처리할 수 없습니다."
        )
    except Exception as error:
        LOGGER.warning("Password reset request failed: %s", type(error).__name__)
        st.session_state.password_reset_request_error = (
            "이메일 요청을 처리하지 못했습니다. 잠시 후 다시 시도해주세요."
        )
    else:
        st.session_state.auth_notice = (
            "가입된 이메일이라면 재설정 메일을 요청했습니다. "
            "받지 못했다면 잠시 후 다시 요청해주세요."
        )
        st.session_state.auth_mode = "login"


def render_password_reset_request():
    st.subheader("비밀번호 찾기")
    st.caption("가입한 이메일로 비밀번호 재설정 링크를 보내드려요.")
    error_message = st.session_state.pop("password_reset_request_error", None)
    if error_message:
        st.error(error_message)
    with st.form("culturelink_password_reset_request"):
        st.text_input(
            "이메일", placeholder="name@example.com", max_chars=254,
            key="password_reset_email"
        )
        st.form_submit_button(
            "재설정 링크 보내기", type="primary", width="stretch",
            on_click=submit_password_reset_request,
        )
    st.button(
        "로그인으로 돌아가기", key="reset_back_login", type="tertiary",
        on_click=set_mode, args=("login",)
    )


def render_password_reset_form():
    st.subheader("새 비밀번호 설정")
    st.caption("새 비밀번호는 8~20자로 입력해주세요.")
    with st.form("culturelink_password_reset"):
        password = st.text_input(
            "새 비밀번호", type="password", max_chars=128,
            key="reset_new_password"
        )
        confirmation = st.text_input(
            "새 비밀번호 확인", type="password", max_chars=128,
            key="reset_password_confirmation"
        )
        submitted = st.form_submit_button(
            "비밀번호 변경", type="primary", width="stretch"
        )
    if submitted:
        if password != confirmation:
            st.error("비밀번호가 일치하지 않습니다.")
        else:
            token = st.session_state.get("password_reset_token", "")
            try:
                SecureAuthService().reset_password(token, password)
            except AuthError as error:
                st.error(ERROR_MESSAGES.get(str(error), "비밀번호를 변경할 수 없습니다."))
            except Exception as error:
                LOGGER.warning("Password reset failed: %s", type(error).__name__)
                st.error("비밀번호를 변경하지 못했습니다. 잠시 후 다시 시도해주세요.")
            else:
                st.session_state.pop("password_reset_token", None)
                st.session_state.auth_mode = "login"
                st.session_state.auth_login_error = None
                st.session_state.auth_notice = "비밀번호를 변경했습니다. 새 비밀번호로 로그인해주세요."
                st.query_params.clear()
                st.rerun()


def render_auth():
    reset_token = st.query_params.get("reset_token")
    if reset_token:
        st.session_state.password_reset_token = reset_token
        st.session_state.auth_mode = "password_reset"
        st.query_params.clear()

    if current_user() and not st.session_state.get("password_reset_token"):
        go_home()
        st.rerun()

    with st.container(key="cl_auth"):

        st.html(
            f"""
            <div class="cl-auth-heading">
                <div class="cl-auth-logo">{BRAND_MARK}</div>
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

        elif st.session_state.auth_mode == "password_reset_request":
            render_password_reset_request()

        elif st.session_state.auth_mode == "password_reset":
            render_password_reset_form()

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
