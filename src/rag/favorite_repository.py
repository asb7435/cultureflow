import re

from mysql_client import transaction
from feature_repository import FeatureRepository


class FavoriteError(Exception):
    pass


EVENT_KEY_PATTERN = re.compile(
    r"SEOUL_[0-9]+"
)


def validate_user_id(user_id):

    if (
        type(user_id) is not int
        or not 1 <= user_id <= 2**64 - 1
    ):
        raise FavoriteError("INVALID_USER_ID")

    return user_id


def validate_event_key(event_key):

    if (
        not isinstance(event_key, str)
        or len(event_key) > 100
        or not EVENT_KEY_PATTERN.fullmatch(event_key)
    ):
        raise FavoriteError("INVALID_EVENT_KEY")

    return event_key


class FavoriteRepository:

    def __init__(self, features=None):

        self.features = (
            features
            if features is not None
            else FeatureRepository()
        )

    @staticmethod
    def _require_user(
        cursor,
        user_id,
        exclusive=False
    ):

        sql = """
            SELECT u.user_id
            FROM users u
            INNER JOIN auth_accounts a
                ON u.user_id = a.user_id
            WHERE u.user_id = %s
              AND u.is_active = TRUE
        """

        sql += (
            " FOR UPDATE"
            if exclusive
            else " FOR SHARE"
        )

        cursor.execute(
            sql,
            (user_id,)
        )

        if not cursor.fetchone():

            raise FavoriteError(
                "ACCESS_DENIED"
            )

    def _require_event(self, event_key):

        rows = self.features.execute(
            """
            SELECT event_key
            FROM cultureflow.silver.events
            WHERE event_key = ?
            LIMIT 1
            """,
            [event_key]
        )

        if not rows:

            raise FavoriteError(
                "EVENT_NOT_FOUND"
            )

    @staticmethod
    def _get_favorite(
        cursor,
        user_id,
        event_key
    ):

        cursor.execute(
            """
            SELECT
                favorite_id,
                user_id,
                event_key,
                created_at,
                updated_at
            FROM favorites
            WHERE user_id = %s
              AND event_key = %s
            """,
            (
                user_id,
                event_key
            )
        )

        return cursor.fetchone()

    @staticmethod
    def _record_activity(
        cursor,
        user_id,
        event_key,
        action_type
    ):

        cursor.execute(
            """
            INSERT INTO user_events (
                user_id,
                event_key,
                action_type,
                search_query
            )
            VALUES (%s, %s, %s, NULL)
            """,
            (
                user_id,
                event_key,
                action_type
            )
        )

        return cursor.lastrowid

    def add_favorite(
        self,
        user_id,
        event_key
    ):

        user_id = validate_user_id(user_id)

        event_key = validate_event_key(
            event_key
        )

        # 외부 조회는 DB 쓰기 트랜잭션 전에 수행해
        # 불필요한 장시간 행 잠금을 방지한다.

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

        self._require_event(event_key)

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id,
                    exclusive=True
                )

                existing = self._get_favorite(
                    cursor,
                    user_id,
                    event_key
                )

                if existing:

                    return {
                        "status": "SKIP",
                        "is_favorite": True,
                        "favorite_id":
                            existing["favorite_id"],
                        "activity_id": None,
                        "event_key": event_key
                    }

                cursor.execute(
                    """
                    INSERT INTO favorites (
                        user_id,
                        event_key
                    )
                    VALUES (%s, %s)
                    """,
                    (
                        user_id,
                        event_key
                    )
                )

                favorite_id = cursor.lastrowid

                activity_id = (
                    self._record_activity(
                        cursor,
                        user_id,
                        event_key,
                        "FAVORITE"
                    )
                )

                return {
                    "status": "INSERT",
                    "is_favorite": True,
                    "favorite_id": favorite_id,
                    "activity_id": activity_id,
                    "event_key": event_key
                }

    def remove_favorite(
        self,
        user_id,
        event_key
    ):

        user_id = validate_user_id(user_id)

        event_key = validate_event_key(
            event_key
        )

        # 삭제 시 행사 마스터 존재 여부를
        # 확인하지 않는다.
        # 종료되거나 제거된 행사도 저장 취소 가능하다.

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id,
                    exclusive=True
                )

                existing = self._get_favorite(
                    cursor,
                    user_id,
                    event_key
                )

                if not existing:

                    return {
                        "status": "SKIP",
                        "is_favorite": False,
                        "favorite_id": None,
                        "activity_id": None,
                        "event_key": event_key
                    }

                cursor.execute(
                    """
                    DELETE FROM favorites
                    WHERE favorite_id = %s
                      AND user_id = %s
                    """,
                    (
                        existing["favorite_id"],
                        user_id
                    )
                )

                if cursor.rowcount != 1:

                    raise FavoriteError(
                        "DELETE_COUNT_MISMATCH"
                    )

                activity_id = (
                    self._record_activity(
                        cursor,
                        user_id,
                        event_key,
                        "UNFAVORITE"
                    )
                )

                return {
                    "status": "DELETE",
                    "is_favorite": False,
                    "favorite_id":
                        existing["favorite_id"],
                    "activity_id": activity_id,
                    "event_key": event_key
                }

    def is_favorite(
        self,
        user_id,
        event_key
    ):

        user_id = validate_user_id(user_id)

        event_key = validate_event_key(
            event_key
        )

        with transaction() as connection:

            with connection.cursor() as cursor:

                self._require_user(
                    cursor,
                    user_id
                )

                return bool(
                    self._get_favorite(
                        cursor,
                        user_id,
                        event_key
                    )
                )

    def list_favorites(
        self,
        user_id,
        limit=100,
        offset=0
    ):

        user_id = validate_user_id(user_id)

        if (
            type(limit) is not int
            or not 1 <= limit <= 500
            or type(offset) is not int
            or not 0 <= offset <= 100000
        ):
            raise FavoriteError(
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
                        favorite_id,
                        event_key,
                        created_at,
                        updated_at
                    FROM favorites
                    WHERE user_id = %s
                    ORDER BY
                        created_at DESC,
                        favorite_id DESC
                    LIMIT %s OFFSET %s
                    """,
                    (
                        user_id,
                        limit,
                        offset
                    )
                )

                return list(
                    cursor.fetchall()
                )
