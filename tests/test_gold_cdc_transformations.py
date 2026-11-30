import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

import build_event_engagement as engagement
import build_user_preferences as preferences
import build_daily_user_activity as daily


GOLD_TABLES = [
    engagement.TARGET_TABLE,
    preferences.TARGET_TABLE,
    daily.TARGET_TABLE
]


# ==========================================
# 1. 공통 검증 함수
# ==========================================

def assert_same(left, right, exclude=None):

    excluded = set(exclude or [])

    columns = [
        column
        for column in left.columns
        if column not in excluded
    ]

    assert set(columns) == {
        column
        for column in right.columns
        if column not in excluded
    }

    left = left.select(*columns)

    right = right.select(*columns)

    assert left.exceptAll(right).count() == 0

    assert right.exceptAll(left).count() == 0


def capture_baselines(spark):

    baselines = {}

    for table in GOLD_TABLES:

        spark.catalog.refreshTable(table)

        df = spark.table(table).persist()

        count = df.count()

        baselines[table] = df

        print("BASELINE:", table, count)

    return baselines


# ==========================================
# 2. 합성 테스트 데이터
# ==========================================

def create_fixtures(spark):

    events = spark.createDataFrame(
        [
            ("E1", "Event 1", "영등포구", "전시/미술"),
            ("E2", "Event 2", None, "기타"),
            ("E3", "Event 3", "   ", None),
            ("E4", "Event 4", "용산구", "공연")
        ],
        """
        event_key STRING,
        title STRING,
        district STRING,
        category STRING
        """
    )

    users = spark.createDataFrame(
        [(1,), (2,), (3,)],
        "user_id LONG"
    ).withColumn(
        "user_id",
        F.col("user_id").cast("decimal(20,0)")
    )

    activities = spark.createDataFrame(
        [
            (1, 1, "E1", "VIEW", "2026-11-29 10:00:00"),
            (2, 1, "E1", "CLICK", "2026-11-29 10:01:00"),
            (3, 2, "E1", "CLICK", "2026-11-29 10:02:00"),
            (4, 1, "E2", "VIEW", "2026-11-29 10:03:00"),
            (5, 2, "E3", "VIEW", "2026-11-29 10:04:00")
        ],
        """
        activity_id LONG,
        user_id LONG,
        event_key STRING,
        action_type STRING,
        occurred_at STRING
        """
    ).withColumn(
        "user_id",
        F.col("user_id").cast("decimal(20,0)")
    ).withColumn(
        "occurred_at",
        F.col("occurred_at").cast("timestamp_ntz")
    )

    favorites = spark.createDataFrame(
        [
            (1, 1, "E1", "2026-11-29 10:05:00"),
            (2, 3, "E1", "2026-11-29 10:06:00")
        ],
        """
        favorite_id LONG,
        user_id LONG,
        event_key STRING,
        updated_at STRING
        """
    ).withColumn(
        "user_id",
        F.col("user_id").cast("decimal(20,0)")
    ).withColumn(
        "updated_at",
        F.col("updated_at").cast("timestamp_ntz")
    )

    return events, users, activities, favorites


# ==========================================
# 3. TC01~02 Fan-out 및 순사용자
# ==========================================

def test_engagement(events, activities, favorites):

    print("\n===== TC01: SPARK FAN-OUT =====")

    result = engagement.build_engagement(
        events,
        activities,
        favorites
    ).persist()

    try:

        engagement.validate_metrics(
            result,
            events,
            activities,
            favorites
        )

        row = result.filter(
            F.col("event_key") == "E1"
        ).first()

        assert row.view_count == 1

        assert row.click_count == 2

        assert row.current_favorite_count == 2

        assert row.total_engagement_actions == 5

        print("VIEWS:", row.view_count)
        print("CLICKS:", row.click_count)
        print("FAVORITES:", row.current_favorite_count)

        print("[PASS] TC01 Spark Fan-out")

        print("\n===== TC02: DISTINCT USERS =====")

        assert row.unique_engaged_users == 3

        print(
            "UNIQUE_ENGAGED_USERS:",
            row.unique_engaged_users
        )

        print("[PASS] TC02 Distinct users")

    finally:

        result.unpersist()


# ==========================================
# 4. TC03 즐겨찾기 삭제 반영
# ==========================================

def test_favorite_removal(
    events,
    activities,
    favorites
):

    print("\n===== TC03: FAVORITE REMOVAL =====")

    remaining = favorites.filter(
        F.col("favorite_id") != 2
    )

    result = engagement.build_engagement(
        events,
        activities,
        remaining
    )

    row = result.filter(
        F.col("event_key") == "E1"
    ).first()

    assert row.current_favorite_count == 1

    assert row.unique_engaged_users == 2

    assert row.total_engagement_actions == 4

    print("FAVORITES_BEFORE: 2")
    print("FAVORITES_AFTER:", row.current_favorite_count)

    print("UNIQUE_USERS_BEFORE: 3")
    print("UNIQUE_USERS_AFTER:", row.unique_engaged_users)

    print("[PASS] TC03 Favorite removal")


# ==========================================
# 5. TC04 NULL 및 공백 차원 처리
# ==========================================

def test_preferences(
    events,
    users,
    activities,
    favorites
):

    print("\n===== TC04: NULL DIMENSIONS =====")

    interactions = preferences.build_interactions(
        activities,
        favorites
    )

    enriched = preferences.enrich_interactions(
        events,
        interactions
    )

    dimensions = preferences.expand_dimensions(
        enriched
    )

    result = preferences.aggregate_preferences(
        dimensions
    ).persist()

    try:

        preferences.validate_preferences(
            result,
            enriched,
            users
        )

        invalid = result.filter(
            F.col("preference_value").isNull()
            | (F.trim("preference_value") == "")
        ).count()

        assert invalid == 0

        # E1: 5건 * 2개 차원
        # E2: 1건 * CATEGORY
        # E3: 유효한 차원 없음
        total = result.agg(
            F.sum("interaction_count")
        ).first()[0]

        assert total == 11

        print("VALID_DIMENSION_INTERACTIONS:", total)

        print("INVALID_DIMENSION_ROWS:", invalid)

        print("[PASS] TC04 NULL dimensions")

    finally:

        result.unpersist()


# ==========================================
# 6. TC05 참여 이력이 없는 행사
# ==========================================

def test_zero_engagement(
    events,
    activities,
    favorites
):

    print("\n===== TC05: ZERO ENGAGEMENT =====")

    result = engagement.build_engagement(
        events,
        activities,
        favorites
    )

    row = result.filter(
        F.col("event_key") == "E4"
    ).first()

    assert result.count() == 4

    for column in engagement.METRIC_COLUMNS:

        assert row[column] == 0, column

    assert row.last_activity_at is None

    print("PRESERVED_EVENTS:", result.count())

    print("ZERO_ENGAGEMENT_EVENTS: 1")

    print("[PASS] TC05 Zero engagement")


# ==========================================
# 7. TC06 DAU 및 참조 오류
# ==========================================

def test_daily_activity(
    spark,
    events,
    users,
    activities
):

    print("\n===== TC06: DAILY ACTIVITY =====")

    extra = spark.createDataFrame(
        [
            (6, 1, None, "SEARCH", "2026-11-29 10:07:00"),
            (7, 99, "UNKNOWN", "CLICK", "2026-11-29 10:08:00"),
            (8, 2, "E1", "VIEW", "2026-11-30 00:00:00")
        ],
        """
        activity_id LONG,
        user_id LONG,
        event_key STRING,
        action_type STRING,
        occurred_at STRING
        """
    ).withColumn(
        "user_id",
        F.col("user_id").cast("decimal(20,0)")
    ).withColumn(
        "occurred_at",
        F.col("occurred_at").cast("timestamp_ntz")
    )

    source = activities.unionByName(extra)

    enriched = daily.enrich_activities(
        source,
        users.select("user_id"),
        events.select("event_key")
    )

    result = daily.aggregate_daily(
        enriched
    ).persist()

    try:

        totals = daily.validate_daily(
            result,
            enriched
        )

        assert result.count() == 2

        assert totals["total_activities"] == 8

        assert totals["missing_user_count"] == 1

        assert totals["missing_event_count"] == 1

        assert totals["matched_event_count"] == 6

        assert totals["daily_active_users"] == 3

        rows = {
            str(row.activity_date): row
            for row in result.collect()
        }

        assert rows[
            "2026-11-29"
        ].daily_active_users == 2

        assert rows[
            "2026-11-30"
        ].daily_active_users == 1

        print("ACTIVITY_DATES: 2")

        print("TOTAL_ACTIVITIES: 8")

        print("MATCHED_EVENTS: 6")

        print("MISSING_USERS: 1")

        print("MISSING_EVENTS: 1")

        print("DAU_SUM_ACROSS_DATES: 3")

        print("[PASS] TC06 Daily activity")

    finally:

        result.unpersist()


# ==========================================
# 8. TC07 실제 데이터 재집계
# ==========================================

def test_recomputation(spark, baselines):

    print("\n===== TC07: GOLD RECOMPUTATION =====")

    events, users, activities, favorites = (
        engagement.load_sources(spark)
    )

    activities, favorites = (
        engagement.prepare_interactions(
            events,
            users,
            activities,
            favorites
        )
    )

    event_result = engagement.build_engagement(
        events,
        activities,
        favorites
    )

    assert_same(
        event_result,
        baselines[engagement.TARGET_TABLE],
        exclude=["refreshed_at"]
    )

    print("[PASS] Event engagement recomputation")

    interactions = preferences.build_interactions(
        activities,
        favorites
    )

    enriched = preferences.enrich_interactions(
        events,
        interactions
    )

    dimensions = preferences.expand_dimensions(
        enriched
    )

    preference_result = (
        preferences.aggregate_preferences(
            dimensions
        )
    )

    assert_same(
        preference_result,
        baselines[preferences.TARGET_TABLE],
        exclude=["refreshed_at"]
    )

    print("[PASS] User preferences recomputation")

    source, all_users, event_keys = (
        daily.load_sources(spark)
    )

    daily_enriched = daily.enrich_activities(
        source,
        all_users,
        event_keys
    )

    daily_result = daily.aggregate_daily(
        daily_enriched
    )

    assert_same(
        daily_result,
        baselines[daily.TARGET_TABLE],
        exclude=["refreshed_at"]
    )

    print("[PASS] Daily activity recomputation")

    print("[PASS] TC07 Gold recomputation")


# ==========================================
# 9. TC08 기존 Gold 데이터 보호
# ==========================================

def test_target_unchanged(spark, baselines):

    print("\n===== TC08: TARGET INTEGRITY =====")

    for table, baseline in baselines.items():

        spark.catalog.refreshTable(table)

        current = spark.table(table)

        assert_same(
            baseline,
            current
        )

        print("[PASS] Unchanged:", table)

    print("[PASS] TC08 Target integrity")


# ==========================================
# 10. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowGoldTransformations")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    baselines = {}

    try:

        print("SPARK_VERSION:", spark.version)

        baselines = capture_baselines(spark)

        events, users, activities, favorites = (
            create_fixtures(spark)
        )

        test_engagement(
            events,
            activities,
            favorites
        )

        test_favorite_removal(
            events,
            activities,
            favorites
        )

        test_preferences(
            events,
            users,
            activities,
            favorites
        )

        test_zero_engagement(
            events,
            activities,
            favorites
        )

        test_daily_activity(
            spark,
            events,
            users,
            activities
        )

        test_recomputation(
            spark,
            baselines
        )

        test_target_unchanged(
            spark,
            baselines
        )

        print("\n===== GOLD TRANSFORMATION SUMMARY =====")

        print("TEST_CASES: 8")
        print("PASSED: 8")
        print("FAILED: 0")
        print("GOLD_MARTS_RECOMPUTED: 3")
        print("METRIC_MISMATCHES: 0")
        print("CHANGED_TARGET_ROWS: 0")

        print("[SUCCESS] Gold transformation tests")

    finally:

        for baseline in baselines.values():

            baseline.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
