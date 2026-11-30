import sys
import secrets

from uuid import uuid4
from unittest.mock import patch

from concurrent.futures import (
    ThreadPoolExecutor
)

sys.path.insert(0, "src/rag")

from mysql_client import transaction

from secure_auth_service import (
    SecureAuthService,
    email_key
)

from feature_repository import FeatureRepository

from favorite_repository import (
    FavoriteRepository,
    FavoriteError
)


def query(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)

            return cursor.fetchall()


def execute(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)


def get_event_keys():

    rows = FeatureRepository().execute(
        """
        SELECT event_key
        FROM cultureflow.gold.event_recommendation
        WHERE event_key LIKE 'SEOUL_%'
        ORDER BY event_key
        LIMIT 2
        """
    )

    keys = [
        row["event_key"]
        for row in rows
    ]

    assert len(keys) == 2

    return keys


def get_actions(user_id, event_key):

    rows = query(
        """
        SELECT
            action_type,
            search_query
        FROM user_events
        WHERE user_id = %s
          AND event_key = %s
        ORDER BY activity_id
        """,
        (user_id, event_key)
    )

    assert all(
        row["search_query"] is None
        for row in rows
    )

    return [
        row["action_type"]
        for row in rows
    ]


def expect_error(function, expected):

    try:

        function()

    except FavoriteError as error:

        assert str(error) == expected, str(error)

        return

    raise AssertionError(
        "EXPECTED_ERROR_NOT_RAISED"
    )


def cleanup(accounts):

    with transaction() as connection:

        with connection.cursor() as cursor:

            for account in accounts:

                user_id = account["user_id"]

                cursor.execute(
                    """
                    DELETE FROM user_events
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM favorites
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM auth_login_attempts
                    WHERE email_key = %s
                    """,
                    (
                        email_key(account["email"]),
                    )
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

    token = uuid4().hex[:12]

    accounts = []

    try:

        event_a, event_b = get_event_keys()

        print("[PASS] TC01 Real event master lookup")

        for suffix in ("A", "B"):

            account = auth.register(
                f"FAV_{suffix}_{token}",
                f"{token}-{suffix.lower()}"
                "@example.invalid",
                secrets.token_urlsafe(12)
            )

            accounts.append(account)

        user_a = accounts[0]["user_id"]

        user_b = accounts[1]["user_id"]

        # TC02: 즐겨찾기 저장 및 행동 기록

        result = repository.add_favorite(
            user_a,
            event_a
        )

        assert result["status"] == "INSERT"

        assert result["is_favorite"] is True

        assert result["activity_id"] > 0

        assert repository.is_favorite(
            user_a,
            event_a
        )

        assert get_actions(
            user_a,
            event_a
        ) == ["FAVORITE"]

        print("[PASS] TC02 Favorite and activity insert")

        # TC03: 중복 저장 방지

        repeated = repository.add_favorite(
            user_a,
            event_a
        )

        assert repeated["status"] == "SKIP"

        assert (
            repeated["favorite_id"]
            == result["favorite_id"]
        )

        assert repeated["activity_id"] is None

        assert get_actions(
            user_a,
            event_a
        ) == ["FAVORITE"]

        print("[PASS] TC03 Duplicate add idempotency")

        # TC04: 영구 저장 검증

        another = FavoriteRepository()

        assert another.is_favorite(
            user_a,
            event_a
        )

        assert len(
            another.list_favorites(user_a)
        ) == 1

        print("[PASS] TC04 Persistent favorite")

        # TC05: 계정 간 즐겨찾기 분리

        assert not repository.is_favorite(
            user_b,
            event_a
        )

        assert not repository.list_favorites(
            user_b
        )

        repository.add_favorite(
            user_b,
            event_a
        )

        assert repository.is_favorite(
            user_b,
            event_a
        )

        print("[PASS] TC05 Account isolation")

        # TC06: 저장 취소 및 행동 기록

        removed = repository.remove_favorite(
            user_a,
            event_a
        )

        assert removed["status"] == "DELETE"

        assert removed["is_favorite"] is False

        assert not repository.is_favorite(
            user_a,
            event_a
        )

        assert repository.is_favorite(
            user_b,
            event_a
        )

        assert get_actions(
            user_a,
            event_a
        ) == [
            "FAVORITE",
            "UNFAVORITE"
        ]

        print("[PASS] TC06 Remove and activity insert")

        # TC07: 중복 취소 방지

        repeated = repository.remove_favorite(
            user_a,
            event_a
        )

        assert repeated["status"] == "SKIP"

        assert repeated["activity_id"] is None

        assert len(
            get_actions(user_a, event_a)
        ) == 2

        print("[PASS] TC07 Duplicate remove idempotency")

        # TC08: 다시 저장하면 별도 행동 기록 생성

        repository.add_favorite(
            user_a,
            event_a
        )

        assert get_actions(
            user_a,
            event_a
        ) == [
            "FAVORITE",
            "UNFAVORITE",
            "FAVORITE"
        ]

        print("[PASS] TC08 Favorite reactivation")

        # TC09: 저장 트랜잭션 Rollback

        with patch.object(
            repository,
            "_record_activity",
            side_effect=RuntimeError(
                "INJECTED_ACTIVITY_FAILURE"
            )
        ):

            try:

                repository.add_favorite(
                    user_a,
                    event_b
                )

            except RuntimeError as error:

                assert str(error) == (
                    "INJECTED_ACTIVITY_FAILURE"
                )

            else:

                raise AssertionError(
                    "FAILURE_NOT_RAISED"
                )

        assert not repository.is_favorite(
            user_a,
            event_b
        )

        assert not get_actions(
            user_a,
            event_b
        )

        print("[PASS] TC09 Insert rollback")

        # TC10: 삭제 트랜잭션 Rollback

        with patch.object(
            repository,
            "_record_activity",
            side_effect=RuntimeError(
                "INJECTED_ACTIVITY_FAILURE"
            )
        ):

            try:

                repository.remove_favorite(
                    user_a,
                    event_a
                )

            except RuntimeError as error:

                assert str(error) == (
                    "INJECTED_ACTIVITY_FAILURE"
                )

            else:

                raise AssertionError(
                    "FAILURE_NOT_RAISED"
                )

        assert repository.is_favorite(
            user_a,
            event_a
        )

        assert len(
            get_actions(user_a, event_a)
        ) == 3

        print("[PASS] TC10 Delete rollback")

        # TC11: 존재하지 않는 행사 차단

        missing_key = (
            "SEOUL_99999999999999999999"
        )

        expect_error(
            lambda: repository.add_favorite(
                user_a,
                missing_key
            ),
            "EVENT_NOT_FOUND"
        )

        print("[PASS] TC11 Unknown event rejection")

        # TC12: 입력값 검증

        expect_error(
            lambda: repository.add_favorite(
                user_a,
                "invalid-event"
            ),
            "INVALID_EVENT_KEY"
        )

        expect_error(
            lambda: repository.list_favorites(0),
            "INVALID_USER_ID"
        )

        expect_error(
            lambda: repository.list_favorites(
                user_a,
                limit=0
            ),
            "INVALID_PAGINATION"
        )

        print("[PASS] TC12 Input validation")

        # TC13: 비활성 계정 차단

        execute(
            """
            UPDATE users
            SET is_active = FALSE
            WHERE user_id = %s
            """,
            (user_a,)
        )

        expect_error(
            lambda: repository.add_favorite(
                user_a,
                event_b
            ),
            "ACCESS_DENIED"
        )

        expect_error(
            lambda: repository.list_favorites(
                user_a
            ),
            "ACCESS_DENIED"
        )

        execute(
            """
            UPDATE users
            SET is_active = TRUE
            WHERE user_id = %s
            """,
            (user_a,)
        )

        print("[PASS] TC13 Inactive account blocked")

        # TC14: 동시 저장 요청

        def add(_):

            return (
                FavoriteRepository()
                .add_favorite(
                    user_a,
                    event_b
                )
            )

        with ThreadPoolExecutor(
            max_workers=3
        ) as executor:

            results = list(
                executor.map(
                    add,
                    range(3)
                )
            )

        statuses = [
            result["status"]
            for result in results
        ]

        assert statuses.count("INSERT") == 1

        assert statuses.count("SKIP") == 2

        assert get_actions(
            user_a,
            event_b
        ) == ["FAVORITE"]

        print("[PASS] TC14 Concurrent add protection")

        # TC15: 동시 삭제 요청

        def remove(_):

            return (
                FavoriteRepository()
                .remove_favorite(
                    user_a,
                    event_b
                )
            )

        with ThreadPoolExecutor(
            max_workers=3
        ) as executor:

            results = list(
                executor.map(
                    remove,
                    range(3)
                )
            )

        statuses = [
            result["status"]
            for result in results
        ]

        assert statuses.count("DELETE") == 1

        assert statuses.count("SKIP") == 2

        assert get_actions(
            user_a,
            event_b
        ) == [
            "FAVORITE",
            "UNFAVORITE"
        ]

        print("[PASS] TC15 Concurrent remove protection")

        # TC16: 저장 목록 및 페이지네이션

        repository.add_favorite(
            user_a,
            event_b
        )

        favorites = repository.list_favorites(
            user_a
        )

        assert {
            row["event_key"]
            for row in favorites
        } == {
            event_a,
            event_b
        }

        page_1 = repository.list_favorites(
            user_a,
            limit=1,
            offset=0
        )

        page_2 = repository.list_favorites(
            user_a,
            limit=1,
            offset=1
        )

        assert page_1 + page_2 == favorites

        print("[PASS] TC16 Favorite pagination")

        # TC17: 행동 로그에 검색 원문 미포함

        for account in accounts:

            rows = query(
                """
                SELECT COUNT(*) AS cnt
                FROM user_events
                WHERE user_id = %s
                  AND search_query IS NOT NULL
                """,
                (account["user_id"],)
            )

            assert rows[0]["cnt"] == 0

        print("[PASS] TC17 Activity data minimization")

    finally:

        cleanup(accounts)

        for account in accounts:

            for table in (
                "favorites",
                "user_events",
                "users",
                "auth_accounts"
            ):

                rows = query(
                    f"""
                    SELECT COUNT(*) AS cnt
                    FROM {table}
                    WHERE user_id = %s
                    """,
                    (account["user_id"],)
                )

                assert rows[0]["cnt"] == 0

        print("[PASS] Synthetic data cleanup")

    print("\n===== FAVORITE REPOSITORY SUMMARY =====")

    print("TEST_CASES: 17")
    print("PASSED: 17")
    print("FAILED: 0")
    print("FAVORITE_PERSISTENCE: PASS")
    print("ACTIVITY_LOGGING: PASS")
    print("ATOMIC_TRANSACTION: PASS")
    print("IDEMPOTENT_MUTATION: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("CONCURRENT_REQUESTS: PASS")
    print("EVENT_VALIDATION: PASS")
    print("DATA_MINIMIZATION: PASS")

    print("[SUCCESS] Favorite repository")


if __name__ == "__main__":

    main()
