import os
import logging
import hashlib

import streamlit as st

from activity_repository import ActivityRepository

from session_auth import (
    current_user_id,
    validate_session
)

from context_builder import ContextBuilder


LOGGER = logging.getLogger(__name__)


def tracking_enabled():

    return (
        os.getenv(
            "CULTURELINK_ACTIVITY_TRACKING",
            "0"
        ) == "1"
    )


def record_search_result(response):

    if not tracking_enabled():
        return []

    user_id = current_user_id()

    if user_id is None:
        return []

    if not validate_session():
        return []

    try:

        return ActivityRepository().record_search(
            current_user_id(),
            response
        )

    except Exception as error:

        LOGGER.warning(
            "Search tracking failed: %s",
            type(error).__name__
        )

        return []


def record_event_action(
    action_type,
    event_key
):

    if not tracking_enabled():
        return False

    if current_user_id() is None:
        return False

    if not validate_session():
        return False

    try:

        ActivityRepository().record(
            current_user_id(),
            action_type,
            event_key
        )

        return True

    except Exception as error:

        LOGGER.warning(
            "Event tracking failed: %s",
            type(error).__name__
        )

        return False


def render_activity_controls(
    source,
    widget_scope
):

    if not tracking_enabled():
        return

    user_id = current_user_id()

    if user_id is None:
        return

    event_key = source.get("event_key")

    if not event_key:
        return

    scope = hashlib.sha256(
        (
            f"{user_id}:"
            f"{widget_scope}:"
            f"{event_key}"
        ).encode("utf-8")
    ).hexdigest()[:24]

    cols = st.columns(2)

    with cols[0]:

        if st.button(
            "행사 상세 보기",
            key=f"activity_view_{scope}",
            width="stretch"
        ):

            record_event_action(
                "VIEW",
                event_key
            )

            st.write(
                source.get("title")
                or "행사 정보"
            )

            st.write(
                source.get("venue")
                or "장소 확인 필요"
            )

            st.caption(
                f"{source.get('start_date') or '-'}"
                " ~ "
                f"{source.get('end_date') or '-'}"
            )

            st.write(
                source.get("price")
                or "요금 확인 필요"
            )

    with cols[1]:

        url = ContextBuilder.safe_url(
            source.get("source_url")
        )

        if url:

            if st.button(
                "공식 페이지 이동",
                key=f"activity_click_{scope}",
                width="stretch"
            ):

                record_event_action(
                    "CLICK",
                    event_key
                )

                st.link_button(
                    "공식 사이트 열기",
                    url,
                    width="stretch"
                )
