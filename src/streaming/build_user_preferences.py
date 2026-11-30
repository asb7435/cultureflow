from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from build_event_engagement import (
    load_sources,
    prepare_interactions,
    validate_unique
)


TARGET_TABLE = "cultureflow.gold.user_preferences"

KEY_COLUMNS = [
    "user_id",
    "preference_type",
    "preference_value"
]

METRIC_COLUMNS = [
    "view_count",
    "click_count",
    "current_favorite_count",
    "interaction_count"
]

PREFERENCE_TYPES = [
    "DISTRICT",
    "CATEGORY"
]


# ==========================================
# 1. 사용자 행동 및 즐겨찾기 통합
# ==========================================

def build_interactions(activities, favorites):

    activity_rows = activities.select(

        "user_id",
        "event_key",

        F.when(
            F.col("action_type") == "VIEW", 1
        ).otherwise(0).cast("long").alias(
            "view_count"
        ),

        F.when(
            F.col("action_type") == "CLICK", 1
        ).otherwise(0).cast("long").alias(
            "click_count"
        ),

        F.lit(0).cast("long").alias(
            "current_favorite_count"
        ),

        F.col("occurred_at").alias(
            "interaction_at"
        )
    )

    favorite_rows = favorites.select(

        "user_id",
        "event_key",

        F.lit(0).cast("long").alias(
            "view_count"
        ),

        F.lit(0).cast("long").alias(
            "click_count"
        ),

        F.lit(1).cast("long").alias(
            "current_favorite_count"
        ),

        F.col("updated_at").alias(
            "interaction_at"
        )
    )

    return activity_rows.unionByName(
        favorite_rows
    )


# ==========================================
# 2. 행사 속성 연결
# ==========================================

def enrich_interactions(events, interactions):

    enriched = interactions.join(

        events.select(
            "event_key",
            "district",
            "category"
        ),

        "event_key",

        "inner"
    )

    assert enriched.count() == (
        interactions.count()
    ), "EVENT_JOIN_COUNT_MISMATCH"

    print("[PASS] Event dimension join")

    return enriched


# ==========================================
# 3. 지역 및 카테고리 차원 생성
# ==========================================

def expand_dimensions(enriched):

    district = enriched.select(

        "user_id",

        F.lit("DISTRICT").alias(
            "preference_type"
        ),

        F.trim("district").alias(
            "preference_value"
        ),

        "view_count",
        "click_count",
        "current_favorite_count",
        "interaction_at"
    )

    category = enriched.select(

        "user_id",

        F.lit("CATEGORY").alias(
            "preference_type"
        ),

        F.trim("category").alias(
            "preference_value"
        ),

        "view_count",
        "click_count",
        "current_favorite_count",
        "interaction_at"
    )

    expanded = district.unionByName(
        category
    )

    invalid_dimension = (

        F.col("preference_value").isNull()

        | (F.col("preference_value") == "")
    )

    excluded = expanded.filter(
        invalid_dimension
    ).count()

    print(
        "EXCLUDED_DIMENSION_ROWS:",
        excluded
    )

    assert expanded.count() == (
        enriched.count() * 2
    )

    return expanded.filter(
        ~invalid_dimension
    )


# ==========================================
# 4. 사용자별 선호도 집계
# ==========================================

def aggregate_preferences(dimensions):

    result = dimensions.groupBy(
        *KEY_COLUMNS
    ).agg(

        F.sum("view_count").alias(
            "view_count"
        ),

        F.sum("click_count").alias(
            "click_count"
        ),

        F.sum("current_favorite_count").alias(
            "current_favorite_count"
        ),

        F.max("interaction_at").alias(
            "last_activity_at"
        )
    )

    return result.withColumn(

        "interaction_count",

        F.col("view_count")

        + F.col("click_count")

        + F.col("current_favorite_count")

    ).withColumn(

        "refreshed_at",

        F.current_timestamp()
    ).select(

        *KEY_COLUMNS,

        *METRIC_COLUMNS,

        "last_activity_at",

        "refreshed_at"
    )


# ==========================================
# 5. 집계 정합성 검증
# ==========================================

def metric_totals(df):

    return df.agg(

        *[
            F.coalesce(
                F.sum(column),
                F.lit(0)
            ).alias(column)

            for column in METRIC_COLUMNS[:3]
        ]

    ).first().asDict()


def validate_preferences(
    result,
    enriched,
    active_users
):

    validate_unique(
        result,
        KEY_COLUMNS,
        "PREFERENCES"
    )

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

    assert result.filter(

        F.col("interaction_count")

        != (
            F.col("view_count")
            + F.col("click_count")
            + F.col("current_favorite_count")
        )

    ).count() == 0

    assert result.filter(

        ~F.col("preference_type").isin(
            *PREFERENCE_TYPES
        )

    ).count() == 0

    assert result.filter(
        F.col("last_activity_at").isNull()
    ).count() == 0

    assert result.filter(
        F.col("interaction_count") <= 0
    ).count() == 0

    invalid_users = result.join(

        active_users,

        "user_id",

        "left_anti"

    ).count()

    assert invalid_users == 0

    print("[PASS] Preference key uniqueness")
    print("[PASS] Active user consistency")
    print("[PASS] Metric consistency")

    # 차원별 원천 집계값과 비교
    # DISTRICT와 CATEGORY는 각각 검증한다.
    for preference_type, column in [

        ("DISTRICT", "district"),
        ("CATEGORY", "category")

    ]:

        eligible = enriched.filter(

            F.col(column).isNotNull()

            & (F.trim(column) != "")
        )

        expected = metric_totals(eligible)

        actual = metric_totals(

            result.filter(

                F.col("preference_type")
                == preference_type
            )
        )

        assert expected == actual, {
            "type": preference_type,
            "expected": expected,
            "actual": actual
        }

        print(
            "DIMENSION:", preference_type,
            "| VIEWS:", actual["view_count"],
            "| CLICKS:", actual["click_count"],
            "| FAVORITES:",
            actual["current_favorite_count"]
        )

    print("[PASS] Dimension metric reconciliation")


# ==========================================
# 6. Gold 스키마 검증 및 저장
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

    assert actual_schema == expected_schema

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
        KEY_COLUMNS,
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
            "CultureFlowUserPreferences"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    cached = []

    try:

        print("SPARK_VERSION:", spark.version)

        (
            events,
            active_users,
            activities,
            favorites
        ) = load_sources(spark)

        (
            activities,
            favorites
        ) = prepare_interactions(

            events,

            active_users,

            activities,

            favorites
        )

        interactions = build_interactions(

            activities,

            favorites

        ).persist()

        cached.append(interactions)

        print(
            "SOURCE_INTERACTIONS:",
            interactions.count()
        )

        enriched = enrich_interactions(

            events,

            interactions

        ).persist()

        cached.append(enriched)

        enriched.count()

        dimensions = expand_dimensions(
            enriched
        )

        result = aggregate_preferences(

            dimensions

        ).persist()

        cached.append(result)

        result.count()

        validate_preferences(

            result,

            enriched,

            active_users
        )

        current = write_gold(
            spark,
            result
        )

        print("\n===== USER PREFERENCES =====")

        current.select(

            *KEY_COLUMNS,

            *METRIC_COLUMNS

        ).orderBy(

            "user_id",

            "preference_type",

            F.col("interaction_count").desc(),

            "preference_value"

        ).show(
            30,
            truncate=False
        )

        print(
            "\n===== USER PREFERENCES SUMMARY ====="
        )

        print(
            "TOTAL_PREFERENCE_ROWS:",
            current.count()
        )

        print(
            "USERS_WITH_PREFERENCES:",
            current.select(
                "user_id"
            ).distinct().count()
        )

        print(
            "DISTRICT_ROWS:",
            current.filter(

                F.col("preference_type")
                == "DISTRICT"

            ).count()
        )

        print(
            "CATEGORY_ROWS:",
            current.filter(

                F.col("preference_type")
                == "CATEGORY"

            ).count()
        )

        print(
            "TOTAL_INTERACTIONS_ACROSS_DIMENSIONS:",
            current.agg(

                F.coalesce(
                    F.sum("interaction_count"),
                    F.lit(0)
                )

            ).first()[0]
        )

        print(
            "[SUCCESS] Gold user preferences"
        )

    finally:

        for df in reversed(cached):

            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
