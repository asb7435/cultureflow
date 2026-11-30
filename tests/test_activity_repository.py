import sys
import secrets

from pathlib import Path
from uuid import uuid4
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

from mysql_client import transaction

from secure_auth_service import SecureAuthService

from feature_repository import FeatureRepository

from favorite_repository import FavoriteError

from activity_repository import (
    ActivityRepository,
    ActivityError
)

from test_favorite_service import cleanup


def read_actions(user_id):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    activity_id,
                    action_type,
                    event_key,
                    search_query,
                    occurred_at
                FROM user_events
                WHERE user_id = %s
                ORDER BY activity_id
                """,
                (user_id,)
            )

            return list(cursor.fetchall())


def expect_error(
    function,
    expected
):

    try:

        function()

    except (ActivityError, FavoriteError) as error:

        assert str(error) == expected, str(error)

        return

    raise AssertionError(
        "EXPECTED_ERROR_NOT_RAISED"
    )


def set_active(user_id, active):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET is_active = %s
                WHERE user_id = %s
                """,
                (active, user_id)
            )


def main():

    auth = SecureAuthService()

    repository = ActivityRepository()

    features = FeatureRepository()

    accounts = []

    token = uuid4().hex[:12]

    try:

        rows = features.execute(
            """
            SELECT event_key
            FROM cultureflow.gold.event_recommendation
            ORDER BY event_key
            LIMIT 2
            """
        )

        assert len(rows) == 2

        event_a = rows[0]["event_key"]

        event_b = rows[1]["event_key"]

        for suffix in ("A", "B"):

            accounts.append(
                auth.register(
                    f"ACTIVITY_{suffix}_{token}",
                    f"{token}-{suffix.lower()}"
                    "@example.invalid",
                    secrets.token_urlsafe(24)
                )
            )

        user_a = accounts[0]["user_id"]

        user_b = accounts[1]["user_id"]

        # TC01: 초기 행동 데이터 확인

        assert not read_actions(user_a)

        assert not read_actions(user_b)

        print("[PASS] TC01 Empty activity baseline")

        # TC02: SEARCH 기록

        result = repository.record(
            user_a,
            "SEARCH"
        )

        assert result["activity_id"] > 0

        assert result["event_key"] is None

        assert result["action_type"] == "SEARCH"

        print("[PASS] TC02 Search activity")

        # TC03: RECOMMEND 기록

        result = repository.record(
            user_a,
            "RECOMMEND",
            event_a
        )

        assert result["event_key"] == event_a

        print("[PASS] TC03 Recommendation activity")

        # TC04: VIEW 기록

        result = repository.record(
            user_a,
            "VIEW",
            event_a
        )

        assert result["action_type"] == "VIEW"

        print("[PASS] TC04 View activity")

        # TC05: CLICK 기록

        result = repository.record(
            user_a,
            "CLICK",
            event_a
        )

        assert result["action_type"] == "CLICK"

        print("[PASS] TC05 Click activity")

        # TC06: 검색 및 추천 노출 일괄 기록

        response = {
            "status": "SUCCESS",
            "answer": "합성 추천 결과",
            "sources": [
                {"event_key": event_a},
                {"event_key": event_b},
                {"event_key": event_a}
            ]
        }

        results = repository.record_search(
            user_a,
            response
        )

        assert len(results) == 3

        assert [
            row["action_type"]
            for row in results
        ] == [
            "SEARCH",
            "RECOMMEND",
            "RECOMMEND"
        ]

        print("[PASS] TC06 Atomic search batch")

        # TC07: 동일 응답 내 추천 행사 중복 제거

        assert {
            row["event_key"]
            for row in results[1:]
        } == {
            event_a,
            event_b
        }

        print("[PASS] TC07 Recommendation deduplication")

        # TC08: 빈 검색 결과 처리

        results = repository.record_search(
            user_a,
            {
                "status": "EMPTY",
                "sources": []
            }
        )

        assert len(results) == 1

        assert results[0]["action_type"] == (
            "SEARCH"
        )

        print("[PASS] TC08 Empty search handling")

        # TC09: 검색 실패 및 추가 질문 요청은
        # 완료된 검색 행동으로 기록하지 않는다.

        before = read_actions(user_a)

        for status in (
            "ERROR",
            "CLARIFICATION_REQUIRED"
        ):

            assert repository.record_search(
                user_a,
                {"status": status}
            ) == []

        assert read_actions(user_a) == before

        print("[PASS] TC09 Failed search excluded")

        # TC10: 잘못된 행동 유형 차단

        expect_error(
            lambda: repository.record(
                user_a,
                "UNKNOWN"
            ),
            "INVALID_ACTION_TYPE"
        )

        # FAVORITE는 기존 Repository 전용

        expect_error(
            lambda: repository.record(
                user_a,
                "FAVORITE",
                event_a
            ),
            "INVALID_ACTION_TYPE"
        )

        print("[PASS] TC10 Action type validation")

        # TC11: 행동별 행사 키 제약

        expect_error(
            lambda: repository.record(
                user_a,
                "SEARCH",
                event_a
            ),
            "SEARCH_EVENT_KEY_NOT_ALLOWED"
        )

        expect_error(
            lambda: repository.record(
                user_a,
                "CLICK"
            ),
            "EVENT_KEY_REQUIRED"
        )

        print("[PASS] TC11 Event key constraints")

        # TC12: 존재하지 않는 행사 차단

        expect_error(
            lambda: repository.record(
                user_a,
                "VIEW",
                "SEOUL_99999999999999999999"
            ),
            "EVENT_NOT_FOUND"
        )

        print("[PASS] TC12 Event master validation")

        # TC13: 사용자별 데이터 격리

        repository.record(
            user_b,
            "SEARCH"
        )

        actions_b = read_actions(user_b)

        assert len(actions_b) == 1

        assert actions_b[0]["event_key"] is None

        assert read_actions(user_a) == before

        print("[PASS] TC13 Account isolation")

        # TC14: 트랜잭션 실패 검증

        original = repository._insert_activity

        def fail_recommend(
            cursor,
            user_id,
            action_type,
            event_key
        ):

            if action_type == "RECOMMEND":

                raise RuntimeError(
                    "INJECTED_ACTIVITY_FAILURE"
                )

            return original(
                cursor,
                user_id,
                action_type,
                event_key
            )

        with patch.object(
            repository,
            "_insert_activity",
            side_effect=fail_recommend
        ):

            try:

                repository.record_search(
                    user_a,
                    response
                )

            except RuntimeError as error:

                assert str(error) == (
                    "INJECTED_ACTIVITY_FAILURE"
                )

            else:

                raise AssertionError(
                    "FAILURE_NOT_RAISED"
                )

        assert read_actions(user_a) == before

        print("[PASS] TC14 Atomic batch rollback")

        # TC15: 비활성 사용자 차단

        set_active(user_a, False)

        expect_error(
            lambda: repository.record(
                user_a,
                "SEARCH"
            ),
            "ACCESS_DENIED"
        )

        set_active(user_a, True)

        assert read_actions(user_a) == before

        print("[PASS] TC15 Inactive user blocked")

        # TC16: 입력값 및 배치 크기 검증

        expect_error(
            lambda: repository.record_batch(
                user_a,
                []
            ),
            "INVALID_ACTIVITY_BATCH"
        )

        expect_error(
            lambda: repository.record(
                0,
                "SEARCH"
            ),
            "INVALID_USER_ID"
        )

        expect_error(
            lambda: repository.record_batch(
                user_a,
                [{
                    "action_type": "SEARCH",
                    "event_key": None,
                    "search_query": "private text"
                }]
            ),
            "INVALID_ACTIVITY"
        )

        print("[PASS] TC16 Input validation")

        # TC17: 민감한 원문 수집 방지

        all_actions = (
            read_actions(user_a)
            + read_actions(user_b)
        )

        assert all(
            row["search_query"] is None
            for row in all_actions
        )

        assert all(
            row["occurred_at"] is not None
            for row in all_actions
        )

        print("[PASS] TC17 Data minimization")

        # TC18: 최종 행동 건수 검증

        actions_a = read_actions(user_a)

        assert len(actions_a) == 8

        assert [
            row["action_type"]
            for row in actions_a
        ].count("SEARCH") == 3

        assert [
            row["action_type"]
            for row in actions_a
        ].count("RECOMMEND") == 3

        assert [
            row["action_type"]
            for row in actions_a
        ].count("VIEW") == 1

        assert [
            row["action_type"]
            for row in actions_a
        ].count("CLICK") == 1

        print("[PASS] TC18 Activity reconciliation")

    finally:

        for account in accounts:

            cleanup(account)

            assert not read_actions(
                account["user_id"]
            )

        print("[PASS] Synthetic data cleanup")

    print("\n===== ACTIVITY REPOSITORY SUMMARY =====")

    print("TEST_CASES: 18")
    print("PASSED: 18")
    print("FAILED: 0")
    print("SEARCH_LOGGING: PASS")
    print("RECOMMEND_LOGGING: PASS")
    print("VIEW_LOGGING: PASS")
    print("CLICK_LOGGING: PASS")
    print("ATOMIC_BATCH: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("DATA_MINIMIZATION: PASS")
    print("ACTIVITY_RECONCILIATION: PASS")

    print("[SUCCESS] Activity repository")


if __name__ == "__main__":

    main()
