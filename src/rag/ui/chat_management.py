import logging

import streamlit as st

from chat_repository import ChatRepository

from session_auth import (
    current_user_id,
    validate_session
)

from chat_persistence import (
    refresh_chat_history,
    start_new_conversation
)


LOGGER = logging.getLogger(__name__)


def rename_chat(conversation_id, title):

    if not validate_session():
        return False

    try:

        ChatRepository().rename_conversation(
            current_user_id(),
            conversation_id,
            title
        )

        refresh_chat_history()

        st.session_state.chat_notice = (
            "채팅 제목이 변경되었습니다."
        )

        return True

    except Exception as error:

        LOGGER.warning(
            "Chat rename failed: %s",
            type(error).__name__
        )

        st.session_state.chat_notice = (
            "채팅 제목을 변경할 수 없습니다."
        )

        return False


def delete_chat(conversation_id):

    if not validate_session():
        return False

    try:

        deleted = ChatRepository().delete_conversation(
            current_user_id(),
            conversation_id
        )

        if not deleted:
            return False

        if (
            st.session_state.conversation_id
            == conversation_id
        ):

            start_new_conversation()

        refresh_chat_history()

        st.session_state.chat_notice = (
            "채팅이 삭제되었습니다."
        )

        return True

    except Exception as error:

        LOGGER.warning(
            "Chat delete failed: %s",
            type(error).__name__
        )

        st.session_state.chat_notice = (
            "채팅을 삭제할 수 없습니다."
        )

        return False


def render_chat_management():

    if current_user_id() is None:
        return

    archives = st.session_state.archives

    if not archives:
        return

    titles = {
        int(archive["id"]): archive["title"]
        for archive in archives
    }

    # 사용자 및 채팅방별 위젯 키를 분리하여
    # 다른 계정의 입력값이 남지 않도록 한다.

    user_id = current_user_id()

    with st.expander(
        "채팅 관리",
        icon=":material/edit_note:"
    ):

        conversation_id = st.selectbox(
            "관리할 채팅",
            options=list(titles),
            format_func=lambda value: titles[value],
            key=f"manage_chat_{user_id}"
        )

        if conversation_id not in titles:
            return

        scope = (
            f"{user_id}_{conversation_id}"
        )

        with st.form(
            f"rename_chat_{scope}",
            clear_on_submit=True
        ):

            title = st.text_input(
                "새 채팅 제목",
                value=titles[conversation_id],
                max_chars=200,
                key=f"rename_title_{scope}"
            )

            submitted = st.form_submit_button(
                "이름 변경",
                width="stretch"
            )

        if submitted:

            if not title.strip():

                st.error(
                    "제목을 입력해주세요."
                )

            else:

                rename_chat(
                    conversation_id,
                    title
                )

                st.rerun()

        with st.form(
            f"delete_chat_{scope}",
            clear_on_submit=True
        ):

            st.caption(
                "삭제하면 해당 채팅과 "
                "모든 메시지가 DB에서 제거됩니다."
            )

            confirmed = st.checkbox(
                "이 채팅을 삭제하는 데 동의합니다.",
                key=f"confirm_delete_{scope}"
            )

            submitted = st.form_submit_button(
                "채팅 삭제",
                width="stretch"
            )

        if submitted:

            if not confirmed:

                st.warning(
                    "삭제 확인란을 선택해주세요."
                )

            else:

                delete_chat(conversation_id)

                st.rerun()
