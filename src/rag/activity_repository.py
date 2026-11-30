from mysql_client import transaction
from feature_repository import FeatureRepository

from favorite_repository import (
    validate_user_id,
    validate_event_key,
    FavoriteRepository
)


class ActivityError(Exception):
    pass


ALLOWED_ACTIONS = frozenset({
    "SEARCH",
    "RECOMMEND",
    "VIEW",
    "CLICK"
})


class ActivityRepository:

    def __init__(self, features=None):

        self.features = (
            features
            if features is not None
            else FeatureRepository()
        )

    @staticmethod
    def validate_action(
        action_type,
        event_key
    ):

        if (
            not isinstance(action_type, str)
            or action_type not in ALLOWED_ACTIONS
        ):

            raise ActivityError(
                "INVALID_ACTION_TYPE"
            )

        if action_type == "SEARCH":

            if event_key is not None:

                raise ActivityError(
                    "SEARCH_EVENT_KEY_NOT_ALLOWED"
                )

        else:

            if event_key is None:

                raise ActivityError(
                    "EVENT_KEY_REQUIRED"
                )

            validate_event_key(event_key)

    def validate_events(self, event_keys):

        keys = sorted(set(event_keys))

        if not keys:

            return

        placeholders = ", ".join(
            "?" for _ in keys
        )

        rows = self.features.execute(
            f"""
            SELECT event_key
            FROM cultureflow.silver.events
            WHERE event_key IN ({placeholders})
            """,
            keys
        )

        found = {
            row["event_key"]
            for row in rows
        }

        if found != set(keys):

            raise ActivityError(
                "EVENT_NOT_FOUND"
            )

    @staticmethod
    def _insert_activity(
        cursor,
        user_id,
        action_type,
        event_key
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

        return {
            "activity_id": cursor.lastrowid,
            "user_id": user_id,
            "event_key": event_key,
            "action_type": action_type
        }

    def record_batch(
        self,
        user_id,
        activities
    ):

        user_id = validate_user_id(user_id)

        if (
            not isinstance(activities, list)
            or not 1 <= len(activities) <= 20
        ):

            raise ActivityError(
                "INVALID_ACTIVITY_BATCH"
            )

        event_keys = []

        normalized = []

        for activity in activities:

            if (
                not isinstance(activity, dict)
                or set(activity) != {
                    "action_type",
                    "event_key"
                }
            ):

                raise ActivityError(
                    "INVALID_ACTIVITY"
                )

            action_type = activity["action_type"]

            event_key = activity["event_key"]

            self.validate_action(
                action_type,
                event_key
            )

            normalized.append(
                (action_type, event_key)
            )

            if event_key is not None:

                event_keys.append(event_key)

        # 인증 계정 사전 확인

        with transaction() as connection:

            with connection.cursor() as cursor:

                FavoriteRepository._require_user(
                    cursor,
                    user_id
                )

        # Trino 조회는 쓰기 트랜잭션 외부에서 수행

        self.validate_events(event_keys)

        results = []

        with transaction() as connection:

            with connection.cursor() as cursor:

                FavoriteRepository._require_user(
                    cursor,
                    user_id
                )

                for action_type, event_key in normalized:

                    result = self._insert_activity(
                        cursor,
                        user_id,
                        action_type,
                        event_key
                    )

                    results.append(result)

        return results

    def record(
        self,
        user_id,
        action_type,
        event_key=None
    ):

        return self.record_batch(
            user_id,
            [
                {
                    "action_type": action_type,
                    "event_key": event_key
                }
            ]
        )[0]

    def record_search(
        self,
        user_id,
        response
    ):

        if not isinstance(response, dict):

            raise ActivityError(
                "INVALID_RESPONSE"
            )

        status = response.get("status")

        if status not in {
            "SUCCESS",
            "EMPTY",
            "CLARIFICATION_REQUIRED",
            "ERROR"
        }:

            raise ActivityError(
                "INVALID_RESPONSE_STATUS"
            )

        if status in {
            "ERROR",
            "CLARIFICATION_REQUIRED"
        }:

            return []

        activities = [
            {
                "action_type": "SEARCH",
                "event_key": None
            }
        ]

        if status == "SUCCESS":

            sources = response.get("sources")

            if (
                not isinstance(sources, list)
                or not 1 <= len(sources) <= 5
            ):

                raise ActivityError(
                    "INVALID_RECOMMENDATION_SOURCES"
                )

            seen = set()

            for source in sources:

                if not isinstance(source, dict):

                    raise ActivityError(
                        "INVALID_SOURCE"
                    )

                key = validate_event_key(
                    source.get("event_key")
                )

                if key in seen:

                    continue

                seen.add(key)

                activities.append({
                    "action_type": "RECOMMEND",
                    "event_key": key
                })

        return self.record_batch(
            user_id,
            activities
        )
