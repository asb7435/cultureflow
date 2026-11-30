import logging

import streamlit as st

from favorite_service import FavoriteService

from session_auth import (
    current_user_id,
    validate_session
)


LOGGER = logging.getLogger(__name__)


def refresh_saved_events():

    user_id = current_user_id()

    if user_id is None:

        return

    try:

        saved = (
            FavoriteService()
            .load_saved_events(user_id)
        )

        st.session_state.saved_events = saved

    except Exception as error:

        LOGGER.warning(
            "Favorite lookup failed: %s",
            type(error).__name__
        )

        st.session_state.favorite_notice = (
            "저장한 행사 목록을 갱신하지 못했습니다."
        )


def change_favorite(source):

    if not validate_session():

        return False

    user_id = current_user_id()

    event_key = source["event_key"]

    try:

        service = FavoriteService()

        # 현재 DB 상태를 기준으로 변경한다.

        current = service.repository.is_favorite(
            user_id,
            event_key
        )

        result = service.set_favorite(
            user_id,
            event_key,
            not current
        )

    except Exception as error:

        LOGGER.warning(
            "Favorite mutation failed: %s",
            type(error).__name__
        )

        st.session_state.favorite_notice = (
            "행사 저장 상태를 변경하지 못했습니다."
        )

        return False

    # DB 트랜잭션이 성공한 이후에만
    # 화면의 저장 상태를 변경한다.

    saved = dict(
        st.session_state.saved_events
    )

    if result["is_favorite"]:

        saved[event_key] = dict(source)

    else:

        saved.pop(event_key, None)

    st.session_state.saved_events = saved

    return True


def render_favorite_notice():

    notice = st.session_state.get(
        "favorite_notice"
    )

    if notice:

        st.warning(notice)

        st.session_state.favorite_notice = None
