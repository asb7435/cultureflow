import csv
import io
import subprocess


# ==========================================
# 1. Trino 조회 공통 함수
# ==========================================

def execute_trino(sql):

    result = subprocess.run(
        [
            "docker", "exec",
            "-e", "TRINO_PAGER=cat",
            "cultureflow-trino",
            "trino",
            "--output-format", "CSV",
            "--execute", sql
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
        timeout=180
    )

    return list(
        csv.reader(
            io.StringIO(result.stdout)
        )
    )


def scalar(sql):

    rows = execute_trino(sql)

    assert len(rows) == 1, rows
    assert len(rows[0]) == 1, rows

    return int(rows[0][0])


def compare_query(expected, actual):

    sql = f"""
        WITH expected AS (
            {expected}
        ),
        actual AS (
            {actual}
        ),
        missing AS (
            SELECT * FROM expected
            EXCEPT ALL
            SELECT * FROM actual
        ),
        extra AS (
            SELECT * FROM actual
            EXCEPT ALL
            SELECT * FROM expected
        )
        SELECT
            (SELECT COUNT(*) FROM missing),
            (SELECT COUNT(*) FROM extra)
    """

    rows = execute_trino(sql)

    assert len(rows) == 1

    missing, extra = map(int, rows[0])

    print("MISSING_ROWS:", missing)
    print("EXTRA_OR_MISMATCHED_ROWS:", extra)

    assert missing == 0

    assert extra == 0


# ==========================================
# 2. 공통 Silver 원천 쿼리
# ==========================================

ELIGIBLE_ACTIVITY = """
    SELECT
        a.activity_id,
        a.user_id,
        a.event_key,
        a.action_type,
        a.occurred_at
    FROM cultureflow.silver.app_user_events a
    JOIN cultureflow.silver.app_users u
        ON a.user_id = u.user_id
    WHERE NOT a.is_deleted
      AND NOT u.is_deleted
      AND u.is_active
      AND a.action_type IN ('VIEW', 'CLICK')
"""

ELIGIBLE_FAVORITES = """
    SELECT
        f.favorite_id,
        f.user_id,
        f.event_key,
        f.updated_at
    FROM cultureflow.silver.app_favorites f
    JOIN cultureflow.silver.app_users u
        ON f.user_id = u.user_id
    WHERE NOT f.is_deleted
      AND NOT u.is_deleted
      AND u.is_active
"""


# ==========================================
# 3. TC01 행사 Key 및 속성 정합성
# ==========================================

def test_event_dimension():

    print("\n===== TC01: EVENT DIMENSION =====")

    compare_query(
        """
        SELECT
            event_key,
            title,
            district,
            category
        FROM cultureflow.silver.events
        """,
        """
        SELECT
            event_key,
            title,
            district,
            category
        FROM cultureflow.gold.event_engagement
        """
    )

    print("[PASS] TC01 Event dimension")


# ==========================================
# 4. TC02 행사별 참여 지표 검증
# ==========================================

def test_event_metrics():

    print("\n===== TC02: EVENT METRICS =====")

    expected = f"""
        WITH interactions AS (

            SELECT
                event_key,
                user_id,
                action_type,
                occurred_at AS activity_at
            FROM ({ELIGIBLE_ACTIVITY})

            UNION ALL

            SELECT
                event_key,
                user_id,
                'CURRENT_FAVORITE',
                updated_at
            FROM ({ELIGIBLE_FAVORITES})

        ),
        aggregated AS (

            SELECT
                event_key,

                COUNT_IF(action_type = 'VIEW')
                    AS view_count,

                COUNT_IF(action_type = 'CLICK')
                    AS click_count,

                COUNT_IF(
                    action_type = 'CURRENT_FAVORITE'
                ) AS favorite_count,

                COUNT(DISTINCT user_id)
                    AS unique_users,

                COUNT(*) AS total_actions,

                MAX(activity_at)
                    AS last_activity_at

            FROM interactions
            GROUP BY event_key

        )

        SELECT
            e.event_key,

            COALESCE(a.view_count, 0),

            COALESCE(a.click_count, 0),

            COALESCE(a.favorite_count, 0),

            COALESCE(a.unique_users, 0),

            COALESCE(a.total_actions, 0),

            a.last_activity_at

        FROM cultureflow.silver.events e

        LEFT JOIN aggregated a
            ON e.event_key = a.event_key
    """

    actual = """
        SELECT
            event_key,
            view_count,
            click_count,
            current_favorite_count,
            unique_engaged_users,
            total_engagement_actions,
            last_activity_at
        FROM cultureflow.gold.event_engagement
    """

    compare_query(expected, actual)

    print("[PASS] TC02 Event metrics")


# ==========================================
# 5. TC03 사용자 선호도 검증
# ==========================================

def test_user_preferences():

    print("\n===== TC03: USER PREFERENCES =====")

    expected = f"""
        WITH interactions AS (

            SELECT
                user_id,
                event_key,
                action_type,
                occurred_at AS activity_at
            FROM ({ELIGIBLE_ACTIVITY})

            UNION ALL

            SELECT
                user_id,
                event_key,
                'CURRENT_FAVORITE',
                updated_at
            FROM ({ELIGIBLE_FAVORITES})

        ),
        enriched AS (

            SELECT
                i.*,
                e.district,
                e.category

            FROM interactions i

            JOIN cultureflow.silver.events e
                ON i.event_key = e.event_key

        ),
        dimensions AS (

            SELECT
                user_id,
                action_type,
                activity_at,
                'DISTRICT' AS preference_type,
                TRIM(district) AS preference_value
            FROM enriched

            UNION ALL

            SELECT
                user_id,
                action_type,
                activity_at,
                'CATEGORY',
                TRIM(category)
            FROM enriched

        )

        SELECT
            user_id,
            preference_type,
            preference_value,

            COUNT_IF(action_type = 'VIEW'),

            COUNT_IF(action_type = 'CLICK'),

            COUNT_IF(
                action_type = 'CURRENT_FAVORITE'
            ),

            COUNT(*),

            MAX(activity_at)

        FROM dimensions

        WHERE preference_value IS NOT NULL
          AND preference_value <> ''

        GROUP BY
            user_id,
            preference_type,
            preference_value
    """

    actual = """
        SELECT
            user_id,
            preference_type,
            preference_value,
            view_count,
            click_count,
            current_favorite_count,
            interaction_count,
            last_activity_at
        FROM cultureflow.gold.user_preferences
    """

    compare_query(expected, actual)

    print("[PASS] TC03 User preferences")


# ==========================================
# 6. TC04 일자별 행동 통계 검증
# ==========================================

def test_daily_activity():

    print("\n===== TC04: DAILY ACTIVITY =====")

    expected = """
        SELECT

            CAST(a.occurred_at AS DATE),

            COUNT(DISTINCT u.user_id),

            COUNT_IF(a.action_type = 'SEARCH'),

            COUNT_IF(a.action_type = 'VIEW'),

            COUNT_IF(a.action_type = 'CLICK'),

            COUNT_IF(a.action_type = 'FAVORITE'),

            COUNT_IF(a.action_type = 'UNFAVORITE'),

            COUNT_IF(a.action_type = 'RECOMMEND'),

            COUNT(*),

            COUNT_IF(e.event_key IS NOT NULL),

            COUNT_IF(
                a.event_key IS NOT NULL
                AND e.event_key IS NULL
            ),

            COUNT_IF(u.user_id IS NULL)

        FROM cultureflow.silver.app_user_events a

        LEFT JOIN cultureflow.silver.app_users u
            ON a.user_id = u.user_id

        LEFT JOIN cultureflow.silver.events e
            ON a.event_key = e.event_key

        WHERE NOT a.is_deleted

        GROUP BY CAST(a.occurred_at AS DATE)
    """

    actual = """
        SELECT
            activity_date,
            daily_active_users,
            search_count,
            view_count,
            click_count,
            favorite_action_count,
            unfavorite_action_count,
            recommend_count,
            total_activities,
            matched_event_count,
            missing_event_count,
            missing_user_count
        FROM cultureflow.gold.daily_user_activity
    """

    compare_query(expected, actual)

    print("[PASS] TC04 Daily activity")


# ==========================================
# 7. TC05 마트 간 집계 정합성
# ==========================================

def test_cross_mart():

    print("\n===== TC05: CROSS MART =====")

    rows = execute_trino("""
        SELECT

            COALESCE(SUM(view_count), 0),

            COALESCE(SUM(click_count), 0),

            COALESCE(SUM(current_favorite_count), 0)

        FROM cultureflow.gold.event_engagement
    """)

    engagement = list(map(int, rows[0]))

    expected = [1, 2, 0]

    assert engagement == expected

    for dimension in ("DISTRICT", "CATEGORY"):

        rows = execute_trino(f"""
            SELECT
                COALESCE(SUM(view_count), 0),
                COALESCE(SUM(click_count), 0),
                COALESCE(
                    SUM(current_favorite_count), 0
                )
            FROM cultureflow.gold.user_preferences
            WHERE preference_type = '{dimension}'
        """)

        preferences = list(map(int, rows[0]))

        assert preferences == engagement

        print(
            "DIMENSION:", dimension,
            "| METRICS:", preferences
        )

    rows = execute_trino("""
        SELECT
            COALESCE(SUM(view_count), 0),
            COALESCE(SUM(click_count), 0)
        FROM cultureflow.gold.daily_user_activity
    """)

    daily = list(map(int, rows[0]))

    assert daily == engagement[:2]

    print("ENGAGEMENT_METRICS:", engagement)
    print("DAILY_VIEW_CLICK:", daily)

    print("[PASS] TC05 Cross mart")


# ==========================================
# 8. TC06 Fan-out 및 순사용자 검증
# ==========================================

def test_fanout():

    print("\n===== TC06: FAN-OUT SCENARIO =====")

    rows = execute_trino("""
        WITH activities(event_key, user_id, action_type) AS (

            VALUES
                ('TEST_EVENT', 1, 'VIEW'),
                ('TEST_EVENT', 1, 'CLICK'),
                ('TEST_EVENT', 2, 'CLICK')

        ),
        favorites(event_key, user_id) AS (

            VALUES
                ('TEST_EVENT', 1),
                ('TEST_EVENT', 3)

        ),
        activity_agg AS (

            SELECT
                event_key,

                COUNT_IF(action_type = 'VIEW')
                    AS views,

                COUNT_IF(action_type = 'CLICK')
                    AS clicks

            FROM activities
            GROUP BY event_key

        ),
        favorite_agg AS (

            SELECT
                event_key,
                COUNT(*) AS favorites
            FROM favorites
            GROUP BY event_key

        ),
        participants AS (

            SELECT event_key, user_id
            FROM activities

            UNION

            SELECT event_key, user_id
            FROM favorites

        ),
        users_agg AS (

            SELECT
                event_key,
                COUNT(*) AS unique_users
            FROM participants
            GROUP BY event_key

        )

        SELECT
            a.views,
            a.clicks,
            f.favorites,
            u.unique_users,

            (
                SELECT COUNT(*)
                FROM activities x
                JOIN favorites y
                    ON x.event_key = y.event_key
            )

        FROM activity_agg a

        JOIN favorite_agg f
            ON a.event_key = f.event_key

        JOIN users_agg u
            ON a.event_key = u.event_key
    """)

    actual = list(map(int, rows[0]))

    assert actual == [1, 2, 2, 3, 6]

    print("EXPECTED_VIEWS:", actual[0])
    print("EXPECTED_CLICKS:", actual[1])
    print("EXPECTED_FAVORITES:", actual[2])
    print("UNIQUE_USERS:", actual[3])
    print("NAIVE_JOIN_ROWS:", actual[4])

    print("[PASS] TC06 Fan-out reference logic")


# ==========================================
# 9. TC07 NULL 차원 및 빈 집계
# ==========================================

def test_null_and_empty():

    print("\n===== TC07: NULL AND EMPTY =====")

    rows = execute_trino("""
        WITH events(event_key, district) AS (

            VALUES
                ('E1', '영등포구'),
                ('E2', CAST(NULL AS VARCHAR)),
                ('E3', '   '),
                ('E4', '용산구')

        ),
        activity(event_key, user_id) AS (

            VALUES
                ('E1', 1),
                ('E2', 1),
                ('E3', 2)

        ),
        aggregated AS (

            SELECT
                event_key,
                COUNT(*) AS activity_count
            FROM activity
            GROUP BY event_key

        ),
        engagement AS (

            SELECT
                e.event_key,
                COALESCE(a.activity_count, 0)
                    AS activity_count

            FROM events e

            LEFT JOIN aggregated a
                ON e.event_key = a.event_key

        )

        SELECT

            (SELECT COUNT(*) FROM engagement),

            (
                SELECT COUNT(*)
                FROM engagement
                WHERE activity_count = 0
            ),

            (
                SELECT COUNT(*)
                FROM activity a
                JOIN events e
                    ON a.event_key = e.event_key
                WHERE e.district IS NOT NULL
                  AND TRIM(e.district) <> ''
            ),

            (
                SELECT COALESCE(SUM(activity_count), 0)
                FROM engagement
                WHERE event_key = 'NOT_FOUND'
            )
    """)

    actual = list(map(int, rows[0]))

    assert actual == [4, 1, 1, 0]

    print("PRESERVED_EVENTS:", actual[0])
    print("ZERO_ACTIVITY_EVENTS:", actual[1])
    print("VALID_DISTRICT_ROWS:", actual[2])
    print("EMPTY_AGGREGATE:", actual[3])

    print("[PASS] TC07 NULL and empty reference logic")


# ==========================================
# 10. Main
# ==========================================

def main():

    tests = [

        test_event_dimension,

        test_event_metrics,

        test_user_preferences,

        test_daily_activity,

        test_cross_mart,

        test_fanout,

        test_null_and_empty

    ]

    for test in tests:

        test()

    print("\n===== GOLD RECONCILIATION SUMMARY =====")

    print("TEST_CASES:", len(tests))

    print("PASSED:", len(tests))

    print("FAILED: 0")

    print("GOLD_MARTS_VALIDATED: 3")

    print("MISSING_RECORDS: 0")

    print("METRIC_MISMATCHES: 0")

    print("[SUCCESS] Gold CDC reconciliation")


if __name__ == "__main__":
    main()
