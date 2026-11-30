import sys
import time

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

from feature_repository import FeatureRepository
from mysql_client import transaction


USER_ID = 46

EVENT_KEY = "SEOUL_160249"

EXPECTED_ACTIVITIES = {
    49: "SEARCH",
    50: "RECOMMEND",
    51: "VIEW",
    52: "CLICK",
    53: "FAVORITE",
    54: "UNFAVORITE"
}

ACTIVITY_IDS = sorted(EXPECTED_ACTIVITIES)

TIMEOUT_SECONDS = 1200

POLL_SECONDS = 30

FEATURES = FeatureRepository()


def trino(sql, params=None):

    return FEATURES.execute(
        sql,
        params or []
    )


def mysql(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)

            return list(cursor.fetchall())


def scalar(sql, params=None):

    rows = trino(sql, params)

    assert len(rows) == 1

    assert len(rows[0]) == 1

    return next(iter(rows[0].values()))


def read_history():

    placeholders = ", ".join(
        "?" for _ in ACTIVITY_IDS
    )

    return trino(
        f"""
        SELECT
            topic,
            kafka_partition,
            kafka_offset,
            entity_id,
            operation,
            is_tombstone,
            dq_status,
            before_json,
            after_json
        FROM cultureflow.silver.cdc_change_history
        WHERE source_table = 'user_events'
          AND entity_id IN ({placeholders})
        ORDER BY
            entity_id,
            kafka_partition,
            kafka_offset
        """,
        ACTIVITY_IDS
    )


def read_current_state():

    return trino(
        """
        SELECT
            activity_id,
            user_id,
            event_key,
            action_type,
            search_query,
            is_deleted,
            deleted_at,
            last_operation,
            last_kafka_offset
        FROM cultureflow.silver.app_user_events
        WHERE user_id = ?
        ORDER BY activity_id
        """,
        [USER_ID]
    )


def wait_for_cdc():

    deadline = (
        time.monotonic()
        + TIMEOUT_SECONDS
    )

    while True:

        history = read_history()

        current = read_current_state()

        created = {
            int(row["entity_id"])

            for row in history

            if row["operation"] == "INSERT"
        }

        deleted = {
            int(row["entity_id"])

            for row in history

            if row["operation"] == "DELETE"
        }

        soft_deleted = {
            int(row["activity_id"])

            for row in current

            if row["is_deleted"]
        }

        expected = set(ACTIVITY_IDS)

        if (
            created == expected
            and deleted == expected
            and soft_deleted == expected
        ):

            return history, current

        print(
            "[CDC STATUS]",
            "CREATE:", len(created),
            "/ 6",
            "| DELETE:", len(deleted),
            "/ 6",
            "| SOFT_DELETE:", len(soft_deleted),
            "/ 6",
            flush=True
        )

        if time.monotonic() >= deadline:

            raise TimeoutError(
                "CDC_CURRENT_STATE_NOT_READY"
            )

        time.sleep(POLL_SECONDS)


def validate_bronze(history):

    checked = set()

    for row in history:

        locator = (
            row["topic"],
            row["kafka_partition"],
            row["kafka_offset"]
        )

        assert locator not in checked

        checked.add(locator)

        bronze = trino(
            """
            SELECT
                topic,
                kafka_partition,
                kafka_offset,
                is_tombstone,
                raw_key IS NOT NULL AS has_key,
                raw_value IS NOT NULL AS has_value
            FROM cultureflow.bronze.cdc_events
            WHERE topic = ?
              AND kafka_partition = ?
              AND kafka_offset = ?
            """,
            list(locator)
        )

        assert len(bronze) == 1, locator

        assert bronze[0]["is_tombstone"] == (
            row["is_tombstone"]
        )

        assert bronze[0]["has_key"]

        if not row["is_tombstone"]:

            assert bronze[0]["has_value"]

    return len(checked)


def validate_history(history):

    import json

    assert len(history) == 18

    expected_operations = {
        "INSERT",
        "DELETE",
        "TOMBSTONE"
    }

    for activity_id in ACTIVITY_IDS:

        rows = [
            row for row in history
            if int(row["entity_id"])
                == activity_id
        ]

        assert len(rows) == 3

        assert {
            row["operation"]
            for row in rows
        } == expected_operations

        by_operation = {
            row["operation"]: row
            for row in rows
        }

        inserted = by_operation["INSERT"]

        deleted = by_operation["DELETE"]

        tombstone = by_operation["TOMBSTONE"]

        assert not inserted["is_tombstone"]

        assert not deleted["is_tombstone"]

        assert tombstone["is_tombstone"]

        assert len({
            row["topic"]
            for row in rows
        }) == 1

        assert len({
            row["kafka_partition"]
            for row in rows
        }) == 1

        assert (
            inserted["kafka_offset"]
            < deleted["kafka_offset"]
            < tombstone["kafka_offset"]
        )

        after = json.loads(
            inserted["after_json"]
        )

        before = json.loads(
            deleted["before_json"]
        )

        expected_action = (
            EXPECTED_ACTIVITIES[activity_id]
        )

        expected_key = (
            None
            if expected_action == "SEARCH"
            else EVENT_KEY
        )

        for image in (after, before):

            assert image["action_type"] == (
                expected_action
            )

            assert image.get("event_key") == (
                expected_key
            )

            assert image.get("search_query") is None

        assert all(
            row["dq_status"] == "PASS"
            for row in rows
        )

    print("HISTORY_INSERT_COUNT: 6")

    print("HISTORY_DELETE_COUNT: 6")

    print("HISTORY_TOMBSTONE_COUNT: 6")

    print("HISTORY_DQ_PASS_COUNT: 18")

    print("[PASS] CDC operation ordering")


def validate_current_state(current):

    assert len(current) == 6

    for row in current:

        activity_id = int(row["activity_id"])

        assert activity_id in (
            EXPECTED_ACTIVITIES
        )

        assert int(row["user_id"]) == USER_ID

        assert row["action_type"] == (
            EXPECTED_ACTIVITIES[activity_id]
        )

        assert row["is_deleted"] is True

        assert row["deleted_at"] is not None

        assert row["last_operation"] == "DELETE"

        assert row["search_query"] is None

        expected_key = (
            None
            if row["action_type"] == "SEARCH"
            else EVENT_KEY
        )

        assert row["event_key"] == expected_key


def validate_user_deletion():

    rows = trino(
        """
        SELECT
            user_id,
            is_deleted,
            last_operation
        FROM cultureflow.silver.app_users
        WHERE user_id = ?
        """,
        [USER_ID]
    )

    assert len(rows) == 1

    assert rows[0]["is_deleted"] is True

    assert rows[0]["last_operation"] == "DELETE"


def validate_favorite_deletion():

    rows = trino(
        """
        SELECT
            favorite_id,
            event_key,
            is_deleted,
            last_operation
        FROM cultureflow.silver.app_favorites
        WHERE user_id = ?
        """,
        [USER_ID]
    )

    assert len(rows) == 1

    assert rows[0]["event_key"] == EVENT_KEY

    assert rows[0]["is_deleted"] is True

    assert rows[0]["last_operation"] == "DELETE"


def expected_engagement():

    rows = trino(
        """
        WITH active_users AS (
            SELECT user_id
            FROM cultureflow.silver.app_users
            WHERE NOT is_deleted
              AND is_active = TRUE
        ),
        activities AS (
            SELECT
                a.user_id,
                a.action_type
            FROM cultureflow.silver.app_user_events a
            INNER JOIN active_users u
                ON a.user_id = u.user_id
            WHERE NOT a.is_deleted
              AND a.event_key = ?
              AND a.action_type IN ('VIEW', 'CLICK')
        ),
        favorites AS (
            SELECT f.user_id
            FROM cultureflow.silver.app_favorites f
            INNER JOIN active_users u
                ON f.user_id = u.user_id
            WHERE NOT f.is_deleted
              AND f.event_key = ?
        ),
        engaged_users AS (
            SELECT user_id FROM activities
            UNION
            SELECT user_id FROM favorites
        )
        SELECT
            (
                SELECT COUNT(*)
                FROM activities
                WHERE action_type = 'VIEW'
            ) AS view_count,
            (
                SELECT COUNT(*)
                FROM activities
                WHERE action_type = 'CLICK'
            ) AS click_count,
            (
                SELECT COUNT(*)
                FROM favorites
            ) AS current_favorite_count,
            (
                SELECT COUNT(*)
                FROM engaged_users
            ) AS unique_engaged_users
        """,
        [EVENT_KEY, EVENT_KEY]
    )

    assert len(rows) == 1

    expected = rows[0]

    expected["total_engagement_actions"] = (
        expected["view_count"]
        + expected["click_count"]
        + expected["current_favorite_count"]
    )

    return expected


def actual_engagement():

    rows = trino(
        """
        SELECT
            view_count,
            click_count,
            current_favorite_count,
            unique_engaged_users,
            total_engagement_actions
        FROM cultureflow.gold.event_engagement
        WHERE event_key = ?
        """,
        [EVENT_KEY]
    )

    assert len(rows) == 1

    return rows[0]


def validate_daily_activity():

    rows = trino(
        """
        WITH expected AS (
            SELECT
                CAST(occurred_at AS DATE)
                    AS activity_date,

                COUNT(*) AS total_activities,

                COUNT_IF(action_type = 'SEARCH')
                    AS search_count,

                COUNT_IF(action_type = 'VIEW')
                    AS view_count,

                COUNT_IF(action_type = 'CLICK')
                    AS click_count,

                COUNT_IF(action_type = 'FAVORITE')
                    AS favorite_action_count,

                COUNT_IF(action_type = 'UNFAVORITE')
                    AS unfavorite_action_count,

                COUNT_IF(action_type = 'RECOMMEND')
                    AS recommend_count

            FROM cultureflow.silver.app_user_events
            WHERE NOT is_deleted
            GROUP BY CAST(occurred_at AS DATE)
        ),
        actual AS (
            SELECT
                activity_date,
                total_activities,
                search_count,
                view_count,
                click_count,
                favorite_action_count,
                unfavorite_action_count,
                recommend_count
            FROM cultureflow.gold.daily_user_activity
        ),
        missing AS (
            SELECT * FROM expected
            EXCEPT ALL
            SELECT * FROM actual
        ),
        unexpected AS (
            SELECT * FROM actual
            EXCEPT ALL
            SELECT * FROM expected
        )
        SELECT
            (SELECT COUNT(*) FROM missing)
                AS missing_count,

            (SELECT COUNT(*) FROM unexpected)
                AS unexpected_count
        """
    )

    assert len(rows) == 1

    return rows[0]


def wait_for_gold():

    deadline = (
        time.monotonic()
        + TIMEOUT_SECONDS
    )

    while True:

        expected = expected_engagement()

        actual = actual_engagement()

        preference_count = scalar(
            """
            SELECT COUNT(*)
            FROM cultureflow.gold.user_preferences
            WHERE user_id = ?
            """,
            [USER_ID]
        )

        daily = validate_daily_activity()

        if (
            expected == actual
            and preference_count == 0
            and daily["missing_count"] == 0
            and daily["unexpected_count"] == 0
        ):

            return actual, daily

        print(
            "[GOLD STATUS]",
            "ENGAGEMENT_MATCH:",
            expected == actual,
            "| DELETED_USER_PREFERENCES:",
            preference_count,
            "| DAILY_MISSING:",
            daily["missing_count"],
            "| DAILY_UNEXPECTED:",
            daily["unexpected_count"],
            flush=True
        )

        if time.monotonic() >= deadline:

            raise TimeoutError(
                "GOLD_RECONCILIATION_NOT_READY"
            )

        time.sleep(POLL_SECONDS)


def main():

    started = time.monotonic()

    print("TEST_USER_ID:", USER_ID)

    print("EVENT_KEY:", EVENT_KEY)

    print("ACTIVITY_IDS:", ACTIVITY_IDS)

    # TC01: 원본 합성 데이터 삭제 확인

    for table in (
        "users",
        "auth_accounts",
        "favorites",
        "user_events"
    ):

        rows = mysql(
            f"""
            SELECT COUNT(*) AS cnt
            FROM {table}
            WHERE user_id = %s
            """,
            (USER_ID,)
        )

        assert rows[0]["cnt"] == 0, table

    print("[PASS] TC01 MySQL cleanup confirmed")

    # TC02: 기존 Lakehouse 테이블 확인

    schemas = {
        "bronze": {
            "cdc_events"
        },
        "silver": {
            "cdc_change_history",
            "app_users",
            "app_favorites",
            "app_user_events"
        },
        "gold": {
            "event_engagement",
            "user_preferences",
            "daily_user_activity"
        }
    }

    for schema, expected in schemas.items():

        tables = trino(
            f"SHOW TABLES FROM cultureflow.{schema}"
        )

        actual = {
            next(iter(row.values()))
            for row in tables
        }

        assert expected <= actual

    print("[PASS] TC02 Lakehouse tables available")

    # TC03: 기존 CDC DAG 결과 확인

    history, current = wait_for_cdc()

    print("[PASS] TC03 CDC propagation")

    # TC04: Bronze/Silver Offset 전수 대조

    bronze_count = validate_bronze(history)

    print("[PASS] TC04 Bronze offset reconciliation")

    print("MATCHED_BRONZE_EVENTS:", bronze_count)

    # TC05: Silver 변경 이력

    validate_history(history)

    print("[PASS] TC05 Silver change history")

    # TC06: Silver 최신 상태

    validate_current_state(current)

    delete_offsets = {
        int(row["entity_id"]): row["kafka_offset"]
        for row in history
        if row["operation"] == "DELETE"
    }

    for row in current:

        activity_id = int(row["activity_id"])

        assert row["last_kafka_offset"] == (
            delete_offsets[activity_id]
        )

    print("[PASS] Current state delete offset reconciliation")


    print("[PASS] TC06 Silver soft delete")

    # TC07: 사용자 삭제 전파

    validate_user_deletion()

    print("[PASS] TC07 User deletion propagation")

    # TC08: 즐겨찾기 삭제 전파

    validate_favorite_deletion()

    print("[PASS] TC08 Favorite deletion propagation")

    # TC09: Silver 활성 행동 데이터 제외

    remaining = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.silver.app_user_events
        WHERE user_id = ?
          AND NOT is_deleted
        """,
        [USER_ID]
    )

    assert remaining == 0

    print("[PASS] TC09 Deleted activity excluded")

    # TC10: Gold 마트 정합성 확인

    actual, daily = wait_for_gold()

    print("[PASS] TC10 Gold engagement reconciliation")

    for key, value in actual.items():

        print(
            key.upper() + ":",
            value
        )

    # TC11: 삭제된 사용자 선호도 제외

    assert scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.gold.user_preferences
        WHERE user_id = ?
        """,
        [USER_ID]
    ) == 0

    print("[PASS] TC11 Deleted user preference excluded")

    # TC12: Daily Activity 전수 정합성

    assert daily["missing_count"] == 0

    assert daily["unexpected_count"] == 0

    print("[PASS] TC12 Daily activity reconciliation")

    print("\n===== SERVICE LAKEHOUSE SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")

    print("SOURCE_CLEANUP: PASS")
    print("BRONZE_RECONCILIATION: PASS")
    print("SILVER_HISTORY: PASS")
    print("SILVER_SOFT_DELETE: PASS")
    print("GOLD_ENGAGEMENT: PASS")
    print("GOLD_PREFERENCES: PASS")
    print("GOLD_DAILY_ACTIVITY: PASS")

    print(
        "TOTAL_DURATION_SECONDS:",
        round(
            time.monotonic() - started,
            3
        )
    )

    print("[SUCCESS] Service Lakehouse CDC")


if __name__ == "__main__":

    main()
