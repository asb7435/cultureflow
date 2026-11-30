import subprocess
import time

from decimal import Decimal

from test_mysql_silver_reconciliation import (
    execute_mysql,
    execute_trino,
    load_mysql,
    load_silver,
    build_index
)

from test_gold_cdc_reconciliation import (
    compare_query,
    test_event_dimension,
    test_event_metrics,
    test_user_preferences,
    test_daily_activity
)


USER_ID = 4
EVENT_KEY = "SEOUL_144670"

EXPECTED_OFFSETS = {
    "cultureflow.cultureflow_app.users:0:11",
    "cultureflow.cultureflow_app.favorites:0:8",
    "cultureflow.cultureflow_app.user_events:0:6"
}


# ==========================================
# 1. 원천 데이터 변경
# ==========================================

def generate_changes():

    baseline = build_index(load_mysql())

    assert len(baseline["users"]) == 2
    assert len(baseline["favorites"]) == 0
    assert len(baseline["user_events"]) == 4

    assert USER_ID in baseline["users"]

    sql = f"""
        START TRANSACTION;

        INSERT INTO favorites (
            user_id,
            event_key
        )
        VALUES (
            {USER_ID},
            '{EVENT_KEY}'
        );

        SELECT JSON_ARRAY(
            'FAVORITE_INSERT',
            ROW_COUNT()
        );

        INSERT INTO user_events (
            user_id,
            event_key,
            action_type
        )
        VALUES (
            {USER_ID},
            '{EVENT_KEY}',
            'FAVORITE'
        );

        SELECT JSON_ARRAY(
            'FAVORITE_ACTION',
            ROW_COUNT()
        );

        INSERT INTO user_events (
            user_id,
            event_key,
            action_type
        )
        VALUES (
            {USER_ID},
            '{EVENT_KEY}',
            'CLICK'
        );

        SELECT JSON_ARRAY(
            'CLICK_ACTION',
            ROW_COUNT()
        );

        COMMIT;
    """

    results = execute_mysql(sql)

    assert results == [
        ["FAVORITE_INSERT", 1],
        ["FAVORITE_ACTION", 1],
        ["CLICK_ACTION", 1]
    ], results

    current = build_index(load_mysql())

    assert len(current["favorites"]) == 1
    assert len(current["user_events"]) == 6

    print("NEW_FAVORITES: 1")
    print("NEW_ACTIVITY_ROWS: 2")
    print("EXPECTED_CDC_MESSAGES: 3")

    print("[PASS] MySQL source changes")


# ==========================================
# 2. Kafka Offset 검증
# ==========================================

def wait_for_cdc():

    command = [
        "docker", "exec",
        "cultureflow-kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic",
        r"cultureflow\.cultureflow_app\."
        r"(users|favorites|user_events)",
        "--time", "-1"
    ]

    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:

        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True,
            timeout=30
        )

        offsets = {
            line.strip()
            for line in result.stdout.splitlines()
            if line.startswith(
                "cultureflow.cultureflow_app."
            )
        }

        if offsets == EXPECTED_OFFSETS:

            for offset in sorted(offsets):

                print("KAFKA_OFFSET:", offset)

            print("[PASS] CDC messages arrived")

            return

        time.sleep(2)

    raise TimeoutError(
        "EXPECTED_CDC_OFFSETS_NOT_REACHED"
    )


# ==========================================
# 3. 통합 파이프라인 실행
# ==========================================

def run_pipeline():

    subprocess.run(
        [
            "python", "-u",
            "scripts/pipeline/run_cdc_pipeline.py"
        ],
        check=True
    )

    print("[PASS] Integrated pipeline execution")


# ==========================================
# 4. MySQL / Silver 정합성
# ==========================================

def validate_source_state():

    mysql = build_index(load_mysql())

    silver = build_index(load_silver())

    expected = {
        "users": 2,
        "favorites": 1,
        "user_events": 6
    }

    for table, expected_count in expected.items():

        assert len(mysql[table]) == expected_count

        assert len(silver[table]) == expected_count

        assert mysql[table] == silver[table], table

        print(
            "TABLE:", table,
            "| ACTIVE_ROWS:", expected_count,
            "| MISMATCH: 0"
        )

    print("[PASS] MySQL Silver reconciliation")


# ==========================================
# 5. Bronze / Silver 건수 검증
# ==========================================

def validate_layer_counts():

    rows = execute_trino("""
        SELECT json_format(
            CAST(
                ARRAY[
                    CAST(
                        (SELECT COUNT(*)
                         FROM cultureflow.bronze.cdc_events)
                        AS VARCHAR
                    ),

                    CAST(
                        (SELECT COUNT(*)
                         FROM cultureflow.silver.cdc_change_history)
                        AS VARCHAR
                    ),

                    CAST(
                        (SELECT COUNT(*)
                         FROM cultureflow.silver.app_users)
                        AS VARCHAR
                    ),

                    CAST(
                        (SELECT COUNT(*)
                         FROM cultureflow.silver.app_favorites)
                        AS VARCHAR
                    ),

                    CAST(
                        (SELECT COUNT(*)
                         FROM cultureflow.silver.app_user_events)
                        AS VARCHAR
                    )
                ] AS JSON
            )
        )
    """)

    assert rows == [
        ["25", "25", "4", "3", "6"]
    ], rows

    print("BRONZE_ROWS: 25")
    print("HISTORY_ROWS: 25")
    print("CURRENT_STATE_ROWS: 13")

    print("[PASS] Layer count reconciliation")


# ==========================================
# 6. 행사 참여 지표 검증
# ==========================================

def validate_engagement():

    expected = """
        SELECT
            CAST(1 AS BIGINT),
            CAST(2 AS BIGINT),
            CAST(1 AS BIGINT),
            CAST(1 AS BIGINT),
            CAST(4 AS BIGINT)
    """

    actual = f"""
        SELECT
            view_count,
            click_count,
            current_favorite_count,
            unique_engaged_users,
            total_engagement_actions
        FROM cultureflow.gold.event_engagement
        WHERE event_key = '{EVENT_KEY}'
    """

    compare_query(expected, actual)

    print("EVENT_KEY:", EVENT_KEY)
    print("VIEWS: 1")
    print("CLICKS: 2")
    print("CURRENT_FAVORITES: 1")
    print("UNIQUE_USERS: 1")
    print("TOTAL_ENGAGEMENT: 4")

    print("[PASS] Gold engagement updated")


# ==========================================
# 7. 사용자 선호도 갱신 검증
# ==========================================

def validate_preferences():

    expected = """
        SELECT *
        FROM (
            VALUES
                (
                    'CATEGORY',
                    '전시/미술',
                    BIGINT '1',
                    BIGINT '2',
                    BIGINT '1',
                    BIGINT '4'
                ),
                (
                    'DISTRICT',
                    '영등포구',
                    BIGINT '1',
                    BIGINT '2',
                    BIGINT '1',
                    BIGINT '4'
                )
        ) AS t(
            preference_type,
            preference_value,
            view_count,
            click_count,
            current_favorite_count,
            interaction_count
        )
    """

    actual = f"""
        SELECT
            preference_type,
            preference_value,
            view_count,
            click_count,
            current_favorite_count,
            interaction_count
        FROM cultureflow.gold.user_preferences
        WHERE user_id = {USER_ID}
    """

    compare_query(expected, actual)

    print("USER_ID:", USER_ID)
    print("DISTRICT_INTERACTIONS: 4")
    print("CATEGORY_INTERACTIONS: 4")

    print("[PASS] Gold preferences updated")


# ==========================================
# 8. 일자별 행동 통계 검증
# ==========================================

def validate_daily():

    expected = """
        SELECT
            BIGINT '1',
            BIGINT '1',
            BIGINT '3',
            BIGINT '1',
            BIGINT '6',
            BIGINT '5',
            BIGINT '0',
            BIGINT '0'
    """

    actual = """
        SELECT
            SUM(search_count),
            SUM(view_count),
            SUM(click_count),
            SUM(favorite_action_count),
            SUM(total_activities),
            SUM(matched_event_count),
            SUM(missing_event_count),
            SUM(missing_user_count)
        FROM cultureflow.gold.daily_user_activity
    """

    compare_query(expected, actual)

    print("SEARCH_COUNT: 1")
    print("VIEW_COUNT: 1")
    print("CLICK_COUNT: 3")
    print("FAVORITE_ACTION_COUNT: 1")
    print("TOTAL_ACTIVITIES: 6")
    print("MATCHED_EVENTS: 5")

    print("[PASS] Gold daily metrics updated")


# ==========================================
# 9. Main
# ==========================================

def main():

    print("\n===== PHASE 1: SOURCE CHANGES =====")

    generate_changes()

    print("\n===== PHASE 2: CDC DELIVERY =====")

    wait_for_cdc()

    print("\n===== PHASE 3: PIPELINE =====")

    run_pipeline()

    print("\n===== PHASE 4: RECONCILIATION =====")

    validate_source_state()

    validate_layer_counts()

    validate_engagement()

    validate_preferences()

    validate_daily()

    # 기존 독립 SQL 정합성 검증 재사용
    # 초기 데이터에 고정된 TC05는 제외
    test_event_dimension()

    test_event_metrics()

    test_user_preferences()

    test_daily_activity()

    print("\n===== CDC GOLD E2E SUMMARY =====")

    print("BRONZE_ROWS: 25")
    print("SILVER_HISTORY_ROWS: 25")
    print("CURRENT_STATE_ROWS: 13")
    print("ACTIVE_STATE_ROWS: 9")
    print("DELETED_STATE_ROWS: 4")
    print("GOLD_MARTS_VALIDATED: 3")
    print("TOTAL_ACTIVITIES: 6")
    print("CURRENT_FAVORITES: 1")
    print("DATA_MISMATCHES: 0")

    print("[SUCCESS] CDC Gold end-to-end test")


if __name__ == "__main__":

    main()
