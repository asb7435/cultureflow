from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from build_event_engagement import (
    validate_unique
)


ACTIVITY_TABLE = "cultureflow.silver.app_user_events"
USERS_TABLE = "cultureflow.silver.app_users"
EVENTS_TABLE = "cultureflow.silver.events"

TARGET_TABLE = "cultureflow.gold.daily_user_activity"

ACTION_METRICS = {
    "SEARCH": "search_count",
    "VIEW": "view_count",
    "CLICK": "click_count",
    "FAVORITE": "favorite_action_count",
    "UNFAVORITE": "unfavorite_action_count",
    "RECOMMEND": "recommend_count"
}

METRIC_COLUMNS = [
    "daily_active_users",
    *ACTION_METRICS.values(),
    "total_activities",
    "matched_event_count",
    "missing_event_count",
    "missing_user_count"
]


# ==========================================
# 1. 원천 데이터 조회 및 검증
# ==========================================

def load_sources(spark):

    for table in [
        ACTIVITY_TABLE,
        USERS_TABLE,
        EVENTS_TABLE
    ]:

        spark.catalog.refreshTable(table)

    activities = (
        spark.table(ACTIVITY_TABLE)
        .filter(~F.col("is_deleted"))
        .select(
            "activity_id",
            "user_id",
            "event_key",
            "action_type",
            "occurred_at"
        )
    )

    users = spark.table(USERS_TABLE).select(
        "user_id"
    )

    events = spark.table(EVENTS_TABLE).select(
        "event_key"
    )

    validate_unique(
        activities,
        ["activity_id"],
        "ACTIVITIES"
    )

    validate_unique(
        users,
        ["user_id"],
        "USERS"
    )

    validate_unique(
        events,
        ["event_key"],
        "EVENTS"
    )

    invalid = activities.filter(

        F.col("user_id").isNull()

        | F.col("occurred_at").isNull()

        | F.col("action_type").isNull()

        | ~F.col("action_type").isin(
            *ACTION_METRICS.keys()
        )

    ).count()

    assert invalid == 0, (
        f"INVALID_ACTIVITY_ROWS: {invalid}"
    )

    print("SOURCE_ACTIVITIES:", activities.count())
    print("[PASS] Source data validation")

    return activities, users, events


# ==========================================
# 2. 사용자 및 행사 참조 정보 연결
# ==========================================

def enrich_activities(activities, users, events):

    user_keys = users.withColumn(
        "user_exists",
        F.lit(True)
    )

    event_keys = events.withColumn(
        "event_exists",
        F.lit(True)
    )

    enriched = (

        activities

        .join(
            user_keys,
            "user_id",
            "left"
        )

        .join(
            event_keys,
            "event_key",
            "left"
        )

        .withColumn(
            "activity_date",
            F.col("occurred_at").cast("date")
        )

        .withColumn(
            "missing_user",
            F.col("user_exists").isNull()
        )

        .withColumn(
            "matched_event",

            F.col("event_key").isNotNull()

            & F.col("event_exists").isNotNull()
        )

        .withColumn(
            "missing_event",

            F.col("event_key").isNotNull()

            & F.col("event_exists").isNull()
        )
    )

    assert enriched.count() == activities.count()

    validate_unique(
        enriched,
        ["activity_id"],
        "ENRICHED"
    )

    print("[PASS] Join cardinality preserved")

    return enriched


# ==========================================
# 3. 조건별 집계 공통 함수
# ==========================================

def count_condition(condition, alias):

    return F.sum(

        F.when(
            condition,
            F.lit(1)
        ).otherwise(
            F.lit(0)
        )

    ).cast("long").alias(alias)


# ==========================================
# 4. 일자별 행동 통계
# ==========================================

def aggregate_daily(enriched):

    action_expressions = [

        count_condition(

            F.col("action_type") == action,

            metric
        )

        for action, metric in ACTION_METRICS.items()
    ]

    result = enriched.groupBy(
        "activity_date"
    ).agg(

        F.countDistinct(

            F.when(
                ~F.col("missing_user"),
                F.col("user_id")
            )

        ).alias("daily_active_users"),

        *action_expressions,

        F.count("*").alias(
            "total_activities"
        ),

        count_condition(
            F.col("matched_event"),
            "matched_event_count"
        ),

        count_condition(
            F.col("missing_event"),
            "missing_event_count"
        ),

        count_condition(
            F.col("missing_user"),
            "missing_user_count"
        )
    )

    return result.withColumn(

        "refreshed_at",

        F.current_timestamp()

    ).select(

        "activity_date",

        *METRIC_COLUMNS,

        "refreshed_at"
    )


# ==========================================
# 5. 집계값 정합성 검증
# ==========================================

def validate_daily(result, enriched):

    validate_unique(
        result,
        ["activity_date"],
        "DAILY"
    )

    for column in METRIC_COLUMNS:

        invalid = result.filter(

            F.col(column).isNull()

            | (F.col(column) < 0)

        ).count()

        assert invalid == 0, column

    action_sum = F.lit(0)

    for metric in ACTION_METRICS.values():

        action_sum = (
            action_sum + F.col(metric)
        )

    assert result.filter(

        action_sum != F.col("total_activities")

    ).count() == 0

    assert result.filter(

        F.col("daily_active_users")

        > F.col("total_activities")

    ).count() == 0

    assert result.filter(

        (
            F.col("matched_event_count")

            + F.col("missing_event_count")
        )

        > F.col("total_activities")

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

    assert totals["total_activities"] == (
        enriched.count()
    )

    for action, metric in ACTION_METRICS.items():

        expected = enriched.filter(

            F.col("action_type") == action

        ).count()

        assert totals[metric] == expected, metric

    reference_metrics = {

        "matched_event_count": "matched_event",

        "missing_event_count": "missing_event",

        "missing_user_count": "missing_user"
    }

    for metric, flag in reference_metrics.items():

        expected = enriched.filter(
            F.col(flag)
        ).count()

        assert totals[metric] == expected, metric

    expected_dau = (

        enriched.filter(
            ~F.col("missing_user")
        )

        .select(
            "activity_date",
            "user_id"
        )

        .distinct()

        .groupBy("activity_date")

        .count()

        .withColumnRenamed(
            "count",
            "expected_dau"
        )
    )

    dau_check = (

        result.select(
            "activity_date",
            "daily_active_users"
        )

        .join(
            expected_dau,
            "activity_date",
            "left"
        )

        .fillna(
            0,
            subset=["expected_dau"]
        )
    )

    assert dau_check.filter(

        F.col("daily_active_users")

        != F.col("expected_dau")

    ).count() == 0

    print("[PASS] Daily grain uniqueness")
    print("[PASS] Action metric reconciliation")
    print("[PASS] Daily active user reconciliation")
    print("[PASS] Reference quality metrics")

    return totals


# ==========================================
# 6. Iceberg 저장 및 정합성 검증
# ==========================================

def write_gold(spark, result):

    spark.catalog.refreshTable(
        TARGET_TABLE
    )

    target = spark.table(
        TARGET_TABLE
    )

    before_count = target.count()

    source = result.select(
        *target.columns
    )

    actual_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field in source.schema.fields
    ]

    expected_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field in target.schema.fields
    ]

    assert actual_schema == expected_schema, {

        "actual": actual_schema,

        "expected": expected_schema
    }

    for field in target.schema.fields:

        if not field.nullable:

            assert source.filter(

                F.col(field.name).isNull()

            ).count() == 0, field.name

    print("[PASS] Gold schema alignment")

    source.writeTo(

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

    assert current.count() == source.count()

    assert source.exceptAll(
        current
    ).count() == 0

    assert current.exceptAll(
        source
    ).count() == 0

    validate_unique(
        current,
        ["activity_date"],
        "FINAL_GOLD"
    )

    print("BEFORE_COUNT:", before_count)

    print("AFTER_COUNT:", current.count())

    print("DUPLICATE_KEYS: 0")

    print("MISSING_RECORDS: 0")

    print("[PASS] Gold write reconciliation")

    return current


# ==========================================
# 7. Main
# ==========================================

def main():

    spark = (

        SparkSession.builder

        .appName(
            "CultureFlowDailyUserActivity"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    cached = []

    try:

        print("SPARK_VERSION:", spark.version)

        print(

            "SESSION_TIMEZONE:",

            spark.conf.get(
                "spark.sql.session.timeZone"
            )
        )

        activities, users, events = (
            load_sources(spark)
        )

        enriched = enrich_activities(

            activities,

            users,

            events

        ).persist()

        cached.append(enriched)

        enriched.count()

        result = aggregate_daily(
            enriched
        ).persist()

        cached.append(result)

        result.count()

        totals = validate_daily(

            result,

            enriched
        )

        current = write_gold(

            spark,

            result
        )

        print("\n===== DAILY USER ACTIVITY =====")

        current.select(

            "activity_date",

            "daily_active_users",

            "search_count",

            "view_count",

            "click_count",

            "total_activities",

            "matched_event_count",

            "missing_event_count",

            "missing_user_count"

        ).orderBy(

            "activity_date"

        ).show(
            30,
            truncate=False
        )

        print(
            "\n===== DAILY ACTIVITY SUMMARY ====="
        )

        print(
            "ACTIVITY_DATE_ROWS:",
            current.count()
        )

        for metric in METRIC_COLUMNS:

            label = metric.upper()

            if metric == "daily_active_users":

                label = "DAU_SUM_ACROSS_DATES"

            print(
                label + ":",
                totals[metric]
            )

        print(
            "[SUCCESS] Gold daily user activity"
        )

    finally:

        for df in reversed(cached):

            df.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
