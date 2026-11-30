from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


EVENTS_TABLE = "cultureflow.silver.events"

USERS_TABLE = "cultureflow.silver.app_users"

ACTIVITY_TABLE = (
    "cultureflow.silver.app_user_events"
)

FAVORITES_TABLE = (
    "cultureflow.silver.app_favorites"
)

TARGET_TABLE = (
    "cultureflow.gold.event_engagement"
)

METRIC_COLUMNS = [
    "view_count",
    "click_count",
    "current_favorite_count",
    "unique_engaged_users",
    "total_engagement_actions"
]


# ==========================================
# 1. 원천 데이터 검증
# ==========================================

def validate_unique(df, keys, label):

    null_condition = reduce(
        lambda a, b: a | b,
        [F.col(key).isNull() for key in keys]
    )

    assert df.filter(
        null_condition
    ).count() == 0, (
        f"{label}_NULL_KEYS"
    )

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicates == 0, (
        f"{label}_DUPLICATE_KEYS: {duplicates}"
    )


def load_sources(spark):

    for table in [
        EVENTS_TABLE,
        USERS_TABLE,
        ACTIVITY_TABLE,
        FAVORITES_TABLE
    ]:

        spark.catalog.refreshTable(table)

    events = spark.table(EVENTS_TABLE).select(
        "event_key",
        "title",
        "district",
        "category"
    )

    users = spark.table(USERS_TABLE)

    activities = spark.table(
        ACTIVITY_TABLE
    ).filter(
        ~F.col("is_deleted")
    )

    favorites = spark.table(
        FAVORITES_TABLE
    ).filter(
        ~F.col("is_deleted")
    )

    validate_unique(
        events,
        ["event_key"],
        "EVENTS"
    )

    validate_unique(
        users,
        ["user_id"],
        "USERS"
    )

    validate_unique(
        activities,
        ["activity_id"],
        "ACTIVITIES"
    )

    validate_unique(
        favorites,
        ["favorite_id"],
        "FAVORITES"
    )

    validate_unique(
        favorites,
        ["user_id", "event_key"],
        "FAVORITE_RELATIONSHIP"
    )

    active_users = users.filter(
        (~F.col("is_deleted"))
        & (F.col("is_active") == True)
    ).select("user_id")

    print("EVENT_ROWS:", events.count())

    print(
        "ACTIVE_USERS:",
        active_users.count()
    )

    print(
        "ACTIVITY_ROWS:",
        activities.count()
    )

    print(
        "ACTIVE_FAVORITES:",
        favorites.count()
    )

    print("[PASS] Source key validation")

    return (
        events,
        active_users,
        activities,
        favorites
    )


# ==========================================
# 2. 참조 무결성 및 집계 대상 확정
# ==========================================

def prepare_interactions(
    events,
    users,
    activities,
    favorites
):

    event_keys = events.select("event_key")

    interaction = activities.filter(
        F.col("action_type").isin(
            "VIEW",
            "CLICK"
        )
    )

    missing_activity_events = (
        interaction.join(
            event_keys,
            "event_key",
            "left_anti"
        ).count()
    )

    missing_favorite_events = (
        favorites.join(
            event_keys,
            "event_key",
            "left_anti"
        ).count()
    )

    print(
        "INVALID_ACTIVITY_EVENT_KEYS:",
        missing_activity_events
    )

    print(
        "INVALID_FAVORITE_EVENT_KEYS:",
        missing_favorite_events
    )

    assert missing_activity_events == 0

    assert missing_favorite_events == 0

    excluded_activities = (
        interaction.join(
            users,
            "user_id",
            "left_anti"
        ).count()
    )

    excluded_favorites = (
        favorites.join(
            users,
            "user_id",
            "left_anti"
        ).count()
    )

    interaction = interaction.join(
        users,
        "user_id",
        "inner"
    )

    favorites = favorites.join(
        users,
        "user_id",
        "inner"
    )

    assert interaction.filter(
        F.col("occurred_at").isNull()
    ).count() == 0

    assert favorites.filter(
        F.col("updated_at").isNull()
    ).count() == 0

    print(
        "EXCLUDED_ACTIVITY_ROWS:",
        excluded_activities
    )

    print(
        "EXCLUDED_FAVORITE_ROWS:",
        excluded_favorites
    )

    print("[PASS] Interaction eligibility")

    return interaction, favorites


# ==========================================
# 3. 행사별 행동 사전 집계
# ==========================================

def aggregate_activities(activities):

    return activities.groupBy(
        "event_key"
    ).agg(

        F.sum(
            F.when(
                F.col("action_type") == "VIEW",
                1
            ).otherwise(0)
        ).cast("long").alias("view_count"),

        F.sum(
            F.when(
                F.col("action_type") == "CLICK",
                1
            ).otherwise(0)
        ).cast("long").alias("click_count"),

        F.max("occurred_at").alias(
            "last_behavior_at"
        )
    )


# ==========================================
# 4. 행사별 즐겨찾기 사전 집계
# ==========================================

def aggregate_favorites(favorites):

    return favorites.groupBy(
        "event_key"
    ).agg(

        F.count("*").alias(
            "current_favorite_count"
        ),

        F.max("updated_at").alias(
            "last_favorite_at"
        )
    )


# ==========================================
# 5. 중복 없는 참여 사용자 집계
# ==========================================

def aggregate_unique_users(
    activities,
    favorites
):

    participants = (

        activities.select(
            "event_key",
            "user_id"
        )

        .unionByName(
            favorites.select(
                "event_key",
                "user_id"
            )
        )

        .dropDuplicates(
            ["event_key", "user_id"]
        )
    )

    return participants.groupBy(
        "event_key"
    ).agg(

        F.count("*").alias(
            "unique_engaged_users"
        )
    )


# ==========================================
# 6. Gold 행사 참여 마트 생성
# ==========================================

def build_engagement(
    events,
    activities,
    favorites
):

    activity_agg = aggregate_activities(
        activities
    )

    favorite_agg = aggregate_favorites(
        favorites
    )

    unique_users = aggregate_unique_users(
        activities,
        favorites
    )

    result = (

        events

        .join(
            activity_agg,
            "event_key",
            "left"
        )

        .join(
            favorite_agg,
            "event_key",
            "left"
        )

        .join(
            unique_users,
            "event_key",
            "left"
        )

        .fillna(
            0,
            subset=[
                "view_count",
                "click_count",
                "current_favorite_count",
                "unique_engaged_users"
            ]
        )
    )

    result = result.withColumn(

        "total_engagement_actions",

        F.col("view_count")

        + F.col("click_count")

        + F.col("current_favorite_count")
    )

    result = result.withColumn(

        "last_activity_at",

        F.greatest(
            "last_behavior_at",
            "last_favorite_at"
        )
    )

    result = result.withColumn(

        "refreshed_at",

        F.current_timestamp()
    )

    return result.select(

        "event_key",

        "title",

        "district",

        "category",

        *METRIC_COLUMNS,

        "last_activity_at",

        "refreshed_at"
    )


# ==========================================
# 7. 집계값 정합성 검증
# ==========================================

def validate_metrics(
    result,
    events,
    activities,
    favorites
):

    validate_unique(
        result,
        ["event_key"],
        "GOLD"
    )

    assert result.count() == events.count()

    missing_events = (

        events.select("event_key")

        .join(
            result.select("event_key"),
            "event_key",
            "left_anti"
        )

        .count()
    )

    assert missing_events == 0

    invalid_metrics = reduce(

        lambda a, b: a | b,

        [
            F.col(column).isNull()
            | (F.col(column) < 0)

            for column in METRIC_COLUMNS
        ]
    )

    assert result.filter(
        invalid_metrics
    ).count() == 0

    invalid_total = result.filter(

        F.col("total_engagement_actions")

        != (

            F.col("view_count")

            + F.col("click_count")

            + F.col("current_favorite_count")
        )
    ).count()

    assert invalid_total == 0

    assert result.filter(

        F.col("unique_engaged_users")

        > F.col("total_engagement_actions")

    ).count() == 0

    assert result.filter(

        (F.col("total_engagement_actions") == 0)

        != F.col("last_activity_at").isNull()

    ).count() == 0

    totals = result.agg(

        *[
            F.coalesce(
                F.sum(column),
                F.lit(0)
            ).alias(column)

            for column in METRIC_COLUMNS
        ]

    ).first().asDict()

    expected_views = activities.filter(
        F.col("action_type") == "VIEW"
    ).count()

    expected_clicks = activities.filter(
        F.col("action_type") == "CLICK"
    ).count()

    expected_favorites = favorites.count()

    assert totals["view_count"] == (
        expected_views
    )

    assert totals["click_count"] == (
        expected_clicks
    )

    assert totals["current_favorite_count"] == (
        expected_favorites
    )

    print("[PASS] Event grain preserved")

    print("[PASS] No missing event keys")

    print("[PASS] Non-negative metrics")

    print("[PASS] Source metric reconciliation")

    return totals


# ==========================================
# 8. 스키마 검증 및 저장
# ==========================================

def write_gold(spark, result):

    target = spark.table(TARGET_TABLE)

    before_count = target.count()

    result = result.select(*target.columns)

    actual_schema = [
        (
            field.name,
            field.dataType.simpleString()
        )
        for field in result.schema.fields
    ]

    target_schema = [
        (
            field.name,
            field.dataType.simpleString()
        )
        for field in target.schema.fields
    ]

    assert actual_schema == target_schema, {
        "actual": actual_schema,
        "expected": target_schema
    }

    for field in target.schema.fields:

        if not field.nullable:

            assert result.filter(
                F.col(field.name).isNull()
            ).count() == 0, field.name

    print("[PASS] Gold schema alignment")

    # 전체 마트 원자적 교체
    # DROP TABLE이나 DELETE 후 INSERT를
    # 사용하지 않음
    result.writeTo(
        TARGET_TABLE
    ).overwrite(
        F.lit(True)
    )

    spark.catalog.refreshTable(
        TARGET_TABLE
    )

    current = spark.table(
        TARGET_TABLE
    )

    assert current.count() == result.count()

    assert result.exceptAll(
        current
    ).count() == 0

    assert current.exceptAll(
        result
    ).count() == 0

    validate_unique(
        current,
        ["event_key"],
        "FINAL_GOLD"
    )

    print("BEFORE_COUNT:", before_count)

    print("AFTER_COUNT:", current.count())

    print("DUPLICATE_KEYS: 0")

    print("MISSING_RECORDS: 0")

    print("[PASS] Gold write reconciliation")

    return current


# ==========================================
# 9. Main
# ==========================================

def main():

    spark = (

        SparkSession.builder

        .appName(
            "CultureFlowEventEngagement"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    result = None

    try:

        print("SPARK_VERSION:", spark.version)

        (
            events,
            active_users,
            activities,
            favorites
        ) = load_sources(spark)

        (
            interactions,
            favorites
        ) = prepare_interactions(

            events,

            active_users,

            activities,

            favorites
        )

        result = build_engagement(

            events,

            interactions,

            favorites

        ).persist()

        result.count()

        totals = validate_metrics(

            result,

            events,

            interactions,

            favorites
        )

        current = write_gold(
            spark,
            result
        )

        engaged_count = current.filter(

            F.col("total_engagement_actions") > 0

        ).count()

        zero_count = current.filter(

            F.col("total_engagement_actions") == 0

        ).count()

        print("\n===== ENGAGED EVENTS =====")

        current.filter(

            F.col("total_engagement_actions") > 0

        ).select(

            "event_key",

            *METRIC_COLUMNS

        ).orderBy(

            F.col(
                "total_engagement_actions"
            ).desc(),

            "event_key"

        ).show(
            20,
            truncate=False
        )

        print(
            "\n===== EVENT ENGAGEMENT SUMMARY ====="
        )

        print("TOTAL_EVENTS:", current.count())

        print("ENGAGED_EVENTS:", engaged_count)

        print("ZERO_ENGAGEMENT_EVENTS:", zero_count)

        print("TOTAL_VIEWS:", totals["view_count"])

        print("TOTAL_CLICKS:", totals["click_count"])

        print(
            "TOTAL_CURRENT_FAVORITES:",
            totals["current_favorite_count"]
        )

        print(
            "TOTAL_ENGAGEMENT_ACTIONS:",
            totals["total_engagement_actions"]
        )

        print(
            "[SUCCESS] Gold event engagement"
        )

    finally:

        if result is not None:

            result.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
