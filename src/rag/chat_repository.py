import json

from datetime import date, datetime
from decimal import Decimal

from mysql_client import transaction


class ChatError(Exception):
    pass


def validate_id(value):

    if (
        type(value) is not int
        or not 1 <= value <= 2**64 - 1
    ):
        raise ChatError("INVALID_ID")

    return value


def validate_text(value, max_length):

    if not isinstance(value, str):
        raise ChatError("INVALID_TEXT")

    value = value.strip()

    if not 1 <= len(value) <= max_length:
        raise ChatError("INVALID_TEXT")

    return value


def generate_title(question):

    question = validate_text(question, 2000)

    title = " ".join(question.split())

    if len(title) > 35:

        title = title[:35] + "…"

    return title


def json_serializer(value):

    if isinstance(value, (date, datetime)):

        return value.isoformat()

    if isinstance(value, Decimal):

        return str(value)

    raise TypeError(
        f"Unsupported JSON type: {type(value).__name__}"
    )


def encode_response(response):

    if not isinstance(response, dict):
        raise ChatError("INVALID_RESPONSE")

    try:

        encoded = json.dumps(
            response,
            ensure_ascii=False,
            default=json_serializer,
            allow_nan=False
        )

    except (TypeError, ValueError):

        raise ChatError(
            "INVALID_RESPONSE"
        ) from None

    if len(encoded.encode("utf-8")) > 1024 * 1024:

        raise ChatError("RESPONSE_TOO_LARGE")

    return encoded


class ChatRepository:

    @staticmethod
    def _require_user(cursor, user_id):

        cursor.execute(
            """
            SELECT u.user_id
            FROM users u
            INNER JOIN auth_accounts a
                ON u.user_id = a.user_id
            WHERE u.user_id = %s
              AND u.is_active = TRUE
            FOR SHARE
            """,
            (user_id,)
        )

        if not cursor.fetchone():

            raise ChatError("ACCESS_DENIED")

    @staticmethod
    def _require_owner(
        cursor,
        user_id,
        conversation_id
    ):

        cursor.execute(
            """
            SELECT
                conversation_id,
                user_id,
                title
            FROM conversations
            WHERE conversation_id = %s
              AND user_id = %s
            FOR UPDATE
            """,
            (conversation_id, user_id)
        )

        conversation = cursor.fetchone()

        if not conversation:

            raise ChatError(
                "CONVERSATION_NOT_FOUND"
            )

        return conversation

    @staticmethod
    def _insert_message(
        cursor,
        conversation_id,
        role,
        content,
        response_json=None
    ):

        cursor.execute(
            """
            INSERT INTO chat_messages (
                conversation_id,
                role,
                content,
                response_json
            )
            VALUES (%s, %s, %s, %s)
            """,
            (
                conversation_id,
                role,
                content,
                response_json
            )
        )

        return cursor.lastrowid

    def save_turn(
        self,
        user_id,
        question,
        response,
        conversation_id=None
    ):

        user_id = validate_id(user_id)

        question = validate_text(
            question, 2000
        )

        response_json = encode_response(
            response
        )

        answer = validate_text(
            response.get("answer"),
            50000
        )

        if conversation_id is not None:

            validate_id(conversation_id)

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                if conversation_id is None:

                    title = generate_title(
                        question
                    )

                    cursor.execute(
                        """
                        INSERT INTO conversations (
                            user_id,
                            title
                        )
                        VALUES (%s, %s)
                        """,
                        (user_id, title)
                    )

                    conversation_id = (
                        cursor.lastrowid
                    )

                else:

                    conversation = (
                        self._require_owner(
                            cursor,
                            user_id,
                            conversation_id
                        )
                    )

                    title = conversation["title"]

                user_message_id = (
                    self._insert_message(
                        cursor,
                        conversation_id,
                        "user",
                        question
                    )
                )

                assistant_message_id = (
                    self._insert_message(
                        cursor,
                        conversation_id,
                        "assistant",
                        answer,
                        response_json
                    )
                )

                cursor.execute(
                    """
                    UPDATE conversations
                    SET updated_at =
                        CURRENT_TIMESTAMP(6)
                    WHERE conversation_id = %s
                      AND user_id = %s
                    """,
                    (
                        conversation_id,
                        user_id
                    )
                )

                return {
                    "conversation_id":
                        conversation_id,

                    "title": title,

                    "user_message_id":
                        user_message_id,

                    "assistant_message_id":
                        assistant_message_id
                }

    def list_conversations(
        self,
        user_id,
        limit=100,
        offset=0
    ):

        user_id = validate_id(user_id)

        if (
            type(limit) is not int
            or not 1 <= limit <= 100
            or type(offset) is not int
            or not 0 <= offset <= 100000
        ):

            raise ChatError(
                "INVALID_PAGINATION"
            )

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                cursor.execute(
                    """
                    SELECT
                        conversation_id,
                        title,
                        created_at,
                        updated_at
                    FROM conversations
                    WHERE user_id = %s
                    ORDER BY
                        updated_at DESC,
                        conversation_id DESC
                    LIMIT %s OFFSET %s
                    """,
                    (
                        user_id,
                        limit,
                        offset
                    )
                )

                return list(cursor.fetchall())

    def get_messages(
        self,
        user_id,
        conversation_id,
        limit=100,
        before_message_id=None
    ):

        user_id = validate_id(user_id)

        conversation_id = validate_id(
            conversation_id
        )

        if (
            type(limit) is not int
            or not 1 <= limit <= 500
        ):

            raise ChatError("INVALID_LIMIT")

        if before_message_id is not None:

            validate_id(before_message_id)

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                self._require_owner(
                    cursor,
                    user_id,
                    conversation_id
                )

                sql = """
                    SELECT
                        message_id,
                        role,
                        content,
                        response_json,
                        created_at
                    FROM chat_messages
                    WHERE conversation_id = %s
                """

                params = [conversation_id]

                if before_message_id is not None:

                    sql += """
                        AND message_id < %s
                    """

                    params.append(
                        before_message_id
                    )

                sql += """
                    ORDER BY message_id DESC
                    LIMIT %s
                """

                params.append(limit)

                cursor.execute(
                    sql,
                    tuple(params)
                )

                rows = list(
                    reversed(cursor.fetchall())
                )

                for row in rows:

                    raw = row["response_json"]

                    if isinstance(
                        raw,
                        (str, bytes)
                    ):

                        row["response_json"] = (
                            json.loads(raw)
                        )

                return rows

    def rename_conversation(
        self,
        user_id,
        conversation_id,
        title
    ):

        user_id = validate_id(user_id)

        conversation_id = validate_id(
            conversation_id
        )

        title = validate_text(title, 200)

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                self._require_owner(
                    cursor,
                    user_id,
                    conversation_id
                )

                cursor.execute(
                    """
                    UPDATE conversations
                    SET title = %s
                    WHERE conversation_id = %s
                      AND user_id = %s
                    """,
                    (
                        title,
                        conversation_id,
                        user_id
                    )
                )

        return title

    def delete_conversation(
        self,
        user_id,
        conversation_id
    ):

        user_id = validate_id(user_id)

        conversation_id = validate_id(
            conversation_id
        )

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                self._require_owner(
                    cursor,
                    user_id,
                    conversation_id
                )

                cursor.execute(
                    """
                    DELETE FROM conversations
                    WHERE conversation_id = %s
                      AND user_id = %s
                    """,
                    (
                        conversation_id,
                        user_id
                    )
                )

                return cursor.rowcount == 1
