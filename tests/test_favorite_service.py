import sys
import secrets

from uuid import uuid4
from datetime import date
from unittest.mock import Mock

sys.path.insert(0, "src/rag")

from mysql_client import transaction

from secure_auth_service import (
    SecureAuthService,
    email_key
)

from favorite_repository import FavoriteRepository
from favorite_service import FavoriteService
from feature_repository import FeatureRepository


def cleanup(account):

    user_id = account["user_id"]

    with transaction() as connection:

        with connection.cursor() as cursor:

            for table in (
                "user_events",
                "favorites"
            ):

                cursor.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

            cursor.execute(
                """
                DELETE FROM auth_login_attempts
                WHERE email_key = %s
                """,
                (email_key(account["email"]),)
            )

            cursor.execute(
                """
                DELETE FROM users
                WHERE user_id = %s
                  AND user_name = %s
                """,
                (
                    user_id,
                    account["user_name"]
                )
            )


def main():

    auth = SecureAuthService()

    repository = FavoriteRepository()

    service = FavoriteService()

    features = FeatureRepository()

    accounts = []

    token = uuid4().hex[:12]

    try:

        for suffix in ("A", "B"):

            accounts.append(
                auth.register(
                    f"FAV_UI_{suffix}_{token}",
                    f"{token}-{suffix.lower()}"
                    "@example.invalid",
                    secrets.token_urlsafe(24)
                )
            )

        user_a = accounts[0]["user_id"]

        user_b = accounts[1]["user_id"]

        rows = features.execute(
            """
            SELECT event_key
            FROM cultureflow.gold.event_recommendation
            ORDER BY event_key
            LIMIT 1
            """
        )

        assert rows

        event_key = rows[0]["event_key"]

        assert service.load_saved_events(
            user_a
        ) == {}

        print("[PASS] TC01 Empty favorite list")

        result = service.set_favorite(
            user_a,
            event_key,
            True
        )

        assert result["status"] == "INSERT"

        print("[PASS] TC02 Favorite service insert")

        saved = service.load_saved_events(
            user_a
        )

        assert list(saved) == [event_key]

        source = saved[event_key]

        assert source["event_key"] == event_key

        assert source["title"]

        assert source["start_date"]

        assert source["end_date"]

        assert source["price"]

        print("[PASS] TC03 MySQL Trino enrichment")

        another = FavoriteService()

        assert another.load_saved_events(
            user_a
        ) == saved

        print("[PASS] TC04 Persistent restoration")

        assert another.load_saved_events(
            user_b
        ) == {}

        print("[PASS] TC05 User isolation")

        ended = features.execute(
            """
            SELECT event_key
            FROM cultureflow.silver.events
            WHERE end_date <
                CAST(
                    current_timestamp
                    AT TIME ZONE 'Asia/Seoul'
                    AS DATE
                )
            ORDER BY event_key
            LIMIT 1
            """
        )

        assert ended

        ended_key = ended[0]["event_key"]

        repository.add_favorite(
            user_a,
            ended_key
        )

        saved = service.load_saved_events(
            user_a
        )

        assert saved[ended_key][
            "event_status"
        ] == "ENDED"

        print("[PASS] TC06 Expired event retained")

        fake_repository = Mock()

        fake_repository.list_favorites.return_value = [
            {"event_key": event_key}
        ]

        fake_features = Mock()

        fake_features.execute.return_value = []

        isolated = FavoriteService(
            repository=fake_repository,
            features=fake_features
        )

        missing = isolated.load_saved_events(
            user_a
        )

        assert missing[event_key][
            "event_status"
        ] == "UNAVAILABLE"

        print("[PASS] TC07 Missing master fallback")

        assert service.format_price({
            "is_free": True
        }) == "무료"

        assert service.format_price({
            "is_free": False,
            "price_parse_status": "SUCCESS",
            "min_price": 10000,
            "max_price": 20000
        }) == "10,000~20,000원"

        assert service.format_price({
            "is_free": None
        }) == "요금 확인 필요"

        print("[PASS] TC08 Price normalization")

        assert service.date_text(
            date(2026, 12, 1)
        ) == "2026-12-01"

        print("[PASS] TC09 Date normalization")

        result = service.set_favorite(
            user_a,
            event_key,
            False
        )

        assert result["status"] == "DELETE"

        assert event_key not in (
            service.load_saved_events(user_a)
        )

        print("[PASS] TC10 Persistent removal")

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT
                        action_type,
                        search_query
                    FROM user_events
                    WHERE user_id = %s
                      AND event_key = %s
                    ORDER BY activity_id
                    """,
                    (
                        user_a,
                        event_key
                    )
                )

                actions = cursor.fetchall()

        assert [
            row["action_type"]
            for row in actions
        ] == [
            "FAVORITE",
            "UNFAVORITE"
        ]

        assert all(
            row["search_query"] is None
            for row in actions
        )

        print("[PASS] TC11 CDC activity source")

    finally:

        for account in accounts:

            cleanup(account)

        print("[PASS] Synthetic data cleanup")

    print("\n===== FAVORITE SERVICE SUMMARY =====")

    print("TEST_CASES: 11")
    print("PASSED: 11")
    print("FAILED: 0")
    print("MYSQL_TRINO_JOIN: PASS")
    print("PERSISTENT_RESTORE: PASS")
    print("ENDED_EVENT_SUPPORT: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("CDC_ACTIVITY_SOURCE: PASS")

    print("[SUCCESS] Favorite service")


if __name__ == "__main__":

    main()
