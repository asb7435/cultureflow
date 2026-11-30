import logging

import streamlit as st

from chat_repository import ChatRepository

from session_auth import (
    current_user_id,
    validate_session
)


LOGGER = logging.getLogger(__name__)


def initialize_chat_storage():

    defaults = {
        "conversation_id": None,
        "chat_notice": None
    }

    for key, value in defaults.items():

        if key not in st.session_state:

            st.session_state[key] = value


def refresh_chat_history():

    user_id = current_user_id()

    if user_id is None:

        return

    try:

        conversations = (
            ChatRepository()
            .list_conversations(user_id)
        )

        st.session_state.archives = [
            {
                "id": str(
                    row["conversation_id"]
                ),
                "title": row["title"],
                "messages": []
            }

            for row in conversations
        ]

    except Exception as error:

        LOGGER.warning(
            "Chat history lookup failed: %s",
            type(error).__name__
        )

        st.session_state.archives = []

        st.session_state.chat_notice = (
            "채팅 목록을 불러오지 못했습니다."
        )


def persist_turn(question, response):

    user_id = current_user_id()

    if user_id is None:

        return False

    if response.get("status") == "ERROR":

        return False

    try:

        result = ChatRepository().save_turn(
            user_id=user_id,
            question=question,
            response=response,
            conversation_id=(
                st.session_state.conversation_id
            )
        )

        st.session_state.conversation_id = (
            result["conversation_id"]
        )

        return True

    except Exception as error:

        LOGGER.warning(
            "Chat persistence failed: %s",
            type(error).__name__
        )

        st.session_state.chat_notice = (
            "답변은 생성되었지만 "
            "채팅 저장을 확인하지 못했습니다."
        )

        return False


def restore_conversation(archive_id):

    if not validate_session():

        return

    user_id = current_user_id()

    try:

        conversation_id = int(archive_id)

        rows = ChatRepository().get_messages(
            user_id,
            conversation_id,
            limit=100
        )

        messages = []

        for row in rows:

            if row["role"] == "user":

                message = {
                    "role": "user",
                    "content": row["content"]
                }

            else:

                message = {
                    "id": "db_" + str(
                        row["message_id"]
                    ),
                    "role": "assistant",
                    "result": (
                        row["response_json"]
                        or {
                            "status": "SUCCESS",
                            "answer": row["content"],
                            "sources": [],
                            "validated_reasons": []
                        }
                    )
                }

            messages.append(message)

        st.session_state.messages = messages

        st.session_state.conversation_id = (
            conversation_id
        )

        st.session_state.page = "chat"

    except Exception as error:

        LOGGER.warning(
            "Chat restore failed: %s",
            type(error).__name__
        )

        st.session_state.chat_notice = (
            "채팅을 불러올 수 없습니다."
        )


def start_new_conversation():

    st.session_state.messages = []

    st.session_state.conversation_id = None

    st.session_state.chat_notice = None

    st.session_state.page = "chat"


def render_chat_notice():

    notice = st.session_state.get(
        "chat_notice"
    )

    if notice:

        st.warning(notice)

        st.session_state.chat_notice = None
