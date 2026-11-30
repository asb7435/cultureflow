import json

from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from cdc_types import (
    decode_unsigned_decimal,
    decode_boolean,
    decode_mysql_datetime
)


HISTORY_TABLE = (
    "cultureflow.silver.cdc_change_history"
)

TABLE_CONFIG = {
    "users": {
        "target": "cultureflow.silver.app_users",
        "pk": "user_id",
        "fields": {
            "user_name": "string",
            "preferred_district": "string",
            "is_active": "boolean",
            "created_at": "timestamp_ntz",
            "updated_at": "timestamp_ntz"
        },
        "required": [
            "user_name",
            "is_active",
            "created_at",
            "updated_at"
        ]
    },
    "favorites": {
        "target": "cultureflow.silver.app_favorites",
        "pk": "favorite_id",
        "fields": {
            "user_id": "decimal(20,0)",
            "event_key": "string",
            "created_at": "timestamp_ntz",
            "updated_at": "timestamp_ntz"
        },
        "required": [
            "user_id",
            "event_key",
            "created_at",
            "updated_at"
        ]
    },
    "user_events": {
        "target": "cultureflow.silver.app_user_events",
        "pk": "activity_id",
        "fields": {
            "user_id": "decimal(20,0)",
            "event_key": "string",
            "action_type": "string",
            "search_query": "string",
            "occurred_at": "timestamp_ntz"
        },
        "required": [
            "user_id",
            "action_type",
            "occurred_at"
        ]
    }
}


# ==========================================
# 1. 데이터 타입 변환
# ==========================================

@F.udf(T.DecimalType(20, 0))
def decimal_udf(value):

    from cdc_types import decode_unsigned_decimal

    return decode_unsigned_decimal(value)


@F.udf(T.BooleanType())
def boolean_udf(value):

    from cdc_types import decode_boolean

    if value is None:
        return None

    if value == "true":
        return True

    if value == "false":
        return False

    return decode_boolean(int(value))


@F.udf(T.StringType())
def datetime_text_udf(value):

    from cdc_types import decode_mysql_datetime

    if value is None:
        return None

    result = decode_mysql_datetime(
        int(value)
    )

    return result.isoformat(
        sep=" ",
        timespec="microseconds"
    )


def convert_field(column, data_type):

    if data_type == "decimal(20,0)":

        return decimal_udf(column)

    if data_type == "boolean":

        return boolean_udf(column)

    if data_type == "timestamp_ntz":

        return datetime_text_udf(
            column
        ).cast("timestamp_ntz")

    if data_type == "string":

        return column

    raise ValueError(
        f"Unsupported type: {data_type}"
    )


# ==========================================
# 2. PK 정합성 및 순서 검증
# ==========================================

def validate_unique(df, key, label):

    null_count = df.filter(
        F.col(key).isNull()
    ).count()

    assert null_count == 0, (
        f"{label}_NULL_KEY: {null_count}"
    )

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicates == 0, (
        f"{label}_DUPLICATE_KEY: {duplicates}"
    )


def validate_history_order(history):

    invalid = (
        history.groupBy("entity_id")
        .agg(
            F.countDistinct(
                "topic",
                "kafka_partition"
            ).alias("locations")
        )
        .filter(
            F.col("locations") != 1
        )
        .count()
    )

    if invalid:

        raise RuntimeError(
            f"ENTITY_PARTITION_CHANGED: {invalid}"
        )

    print("[PASS] Entity partition consistency")


# ==========================================
# 3. 엔티티별 최신 변경 이벤트 추출
# ==========================================

def select_latest(history, source_table):

    changes = history.filter(

        (F.col("source_table") == source_table)

        & (~F.col("is_tombstone"))
    )

    validate_history_order(changes)

    window = (
        Window.partitionBy("entity_id")
        .orderBy(
            F.col("kafka_offset").desc()
        )
    )

    latest = (
        changes
        .withColumn(
            "rn",
            F.row_number().over(window)
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    validate_unique(
        latest,
        "entity_id",
        "LATEST"
    )

    return latest


# ==========================================
# 4. Current State 생성
# ==========================================

def build_current_state(latest, config):

    pk = config["pk"]

    source = latest.withColumn(

        "image_json",

        F.when(
            F.col("operation") == "DELETE",
            F.col("before_json")
        ).otherwise(
            F.col("after_json")
        )
    )

    business_columns = []

    for column, data_type in (
        config["fields"].items()
    ):

        raw = F.get_json_object(
            F.col("image_json"),
            "$." + column
        )

        business_columns.append(

            convert_field(
                raw,
                data_type
            ).alias(column)
        )

    deleted = (
        F.col("operation") == "DELETE"
    )

    return source.select(

        F.col("entity_id").alias(pk),

        *business_columns,

        deleted.alias("is_deleted"),

        F.when(
            deleted,
            F.col("source_event_at")
        ).otherwise(
            F.lit(None).cast("timestamp")
        ).alias("deleted_at"),

        F.col("operation").alias(
            "last_operation"
        ),

        F.col("topic").alias(
            "last_topic"
        ),

        F.col("kafka_partition").alias(
            "last_kafka_partition"
        ),

        F.col("kafka_offset").alias(
            "last_kafka_offset"
        ),

        F.col("source_file").alias(
            "last_source_file"
        ),

        F.col("source_position").alias(
            "last_source_position"
        ),

        F.col("source_row").alias(
            "last_source_row"
        ),

        F.col("source_event_at").alias(
            "last_source_event_at"
        ),

        "dq_status",

        "dq_warnings",

        F.current_timestamp().alias(
            "silver_processed_at"
        )
    )


# ==========================================
# 5. 스키마 및 품질 검증
# ==========================================

def validate_state(source, target, config):

    pk = config["pk"]

    validate_unique(source, pk, "SOURCE")

    validate_unique(target, pk, "TARGET")

    source_types = {
        field.name: field.dataType.simpleString()
        for field in source.schema.fields
    }

    target_types = {
        field.name: field.dataType.simpleString()
        for field in target.schema.fields
    }

    assert source_types == target_types, {
        "source": source_types,
        "target": target_types
    }

    for field in target.schema.fields:

        if not field.nullable:

            invalid = source.filter(
                F.col(field.name).isNull()
            ).count()

            assert invalid == 0, field.name

    active = source.filter(
        ~F.col("is_deleted")
    )

    for column in config["required"]:

        assert active.filter(
            F.col(column).isNull()
        ).count() == 0, column

    invalid_delete = source.filter(

        F.col("is_deleted")

        != (
            F.col("last_operation")
            == "DELETE"
        )
    ).count()

    assert invalid_delete == 0

    print("[PASS] Current state schema and DQ")


# ==========================================
# 6. 변경 분류
# ==========================================

def classify_changes(source, target, pk):

    joined = source.alias("s").join(

        target.alias("t"),

        F.col(f"s.{pk}") == F.col(f"t.{pk}"),

        "inner"
    )

    invalid_partition = joined.filter(

        ~F.col("s.last_topic").eqNullSafe(
            F.col("t.last_topic")
        )

        | ~F.col(
            "s.last_kafka_partition"
        ).eqNullSafe(
            F.col("t.last_kafka_partition")
        )

    ).count()

    if invalid_partition:

        raise RuntimeError(
            "TARGET_PARTITION_CONFLICT: "
            f"{invalid_partition}"
        )

    compare_columns = [
        column
        for column in source.columns
        if column != "silver_processed_at"
    ]

    same_data = F.lit(True)

    for column in compare_columns:

        same_data = same_data & (

            F.col(f"s.{column}").eqNullSafe(
                F.col(f"t.{column}")
            )
        )

    same_offset = (

        F.col("s.last_kafka_offset")

        == F.col("t.last_kafka_offset")
    )

    conflict_count = joined.filter(

        same_offset & (~same_data)

    ).count()

    if conflict_count:

        raise RuntimeError(
            f"CURRENT_STATE_CONFLICT: {conflict_count}"
        )

    insert_count = (

        source.select(pk)

        .join(
            target.select(pk),
            pk,
            "left_anti"
        )

        .count()
    )

    update_count = joined.filter(

        F.col("s.last_kafka_offset")

        > F.col("t.last_kafka_offset")

    ).count()

    stale_count = joined.filter(

        F.col("s.last_kafka_offset")

        < F.col("t.last_kafka_offset")

    ).count()

    replay_count = joined.filter(
        same_offset
    ).count()

    return {
        "insert": insert_count,
        "update": update_count,
        "stale": stale_count,
        "replay": replay_count
    }


# ==========================================
# 7. Iceberg MERGE
# ==========================================

def merge_state(source, config):

    spark = source.sparkSession

    target = config["target"]

    pk = config["pk"]

    view = "cdc_state_" + uuid4().hex

    source.createOrReplaceTempView(view)

    try:

        spark.sql(f"""

            MERGE INTO {target} AS t

            USING {view} AS s

            ON t.{pk} = s.{pk}

            WHEN MATCHED

                AND t.last_topic = s.last_topic

                AND t.last_kafka_partition =
                    s.last_kafka_partition

                AND s.last_kafka_offset >
                    t.last_kafka_offset

            THEN UPDATE SET *

            WHEN NOT MATCHED THEN INSERT *

        """)

    finally:

        spark.catalog.dropTempView(view)

    print("[PASS] Current state MERGE")


# ==========================================
# 8. 적재 후 정합성 검증
# ==========================================

def reconcile(
    spark,
    source,
    config,
    before_count,
    metrics
):

    table = config["target"]

    pk = config["pk"]

    spark.catalog.refreshTable(table)

    target = spark.table(table)

    validate_unique(
        target,
        pk,
        "FINAL_TARGET"
    )

    after_count = target.count()

    assert after_count == (
        before_count + metrics["insert"]
    ), after_count

    missing = (

        source.select(pk)

        .join(
            target.select(pk),
            pk,
            "left_anti"
        )

        .count()
    )

    assert missing == 0

    matched = source.alias("s").join(

        target.alias("t"),

        F.col(f"s.{pk}") == F.col(f"t.{pk}"),

        "inner"
    )

    older_target = matched.filter(

        F.col("t.last_kafka_offset")

        < F.col("s.last_kafka_offset")

    ).count()

    assert older_target == 0

    same_offset = (

        F.col("s.last_kafka_offset")

        == F.col("t.last_kafka_offset")
    )

    same_data = F.lit(True)

    for column in source.columns:

        if column == "silver_processed_at":
            continue

        same_data = same_data & (

            F.col(f"s.{column}").eqNullSafe(
                F.col(f"t.{column}")
            )
        )

    mismatch = matched.filter(

        same_offset & (~same_data)

    ).count()

    assert mismatch == 0

    active_count = target.filter(
        ~F.col("is_deleted")
    ).count()

    deleted_count = target.filter(
        F.col("is_deleted")
    ).count()

    print("BEFORE_COUNT:", before_count)
    print("AFTER_COUNT:", after_count)
    print("ACTIVE_ROWS:", active_count)
    print("DELETED_ROWS:", deleted_count)
    print("DUPLICATE_KEYS: 0")
    print("STATE_MISMATCHES: 0")

    print("[PASS] Current state reconciliation")

    return (
        after_count,
        active_count,
        deleted_count
    )


# ==========================================
# 9. 테이블별 ETL 처리
# ==========================================

def process_table(spark, history, source_table):

    config = TABLE_CONFIG[source_table]

    table = config["target"]

    print(
        f"\n===== {source_table.upper()} ====="
    )

    spark.catalog.refreshTable(table)

    target = spark.table(table)

    before_count = target.count()

    latest = select_latest(
        history,
        source_table
    )

    source = build_current_state(
        latest,
        config
    ).persist()

    try:

        input_count = source.count()

        print(
            "LATEST_ENTITY_COUNT:",
            input_count
        )

        validate_state(
            source,
            target,
            config
        )

        source = source.select(
            *target.columns
        )

        metrics = classify_changes(
            source,
            target,
            config["pk"]
        )

        assert sum(
            metrics.values()
        ) == input_count

        print(
            "INSERT_COUNT:",
            metrics["insert"]
        )

        print(
            "UPDATE_COUNT:",
            metrics["update"]
        )

        print(
            "REPLAY_SKIP_COUNT:",
            metrics["replay"]
        )

        print(
            "STALE_SKIP_COUNT:",
            metrics["stale"]
        )

        if (
            metrics["insert"]
            + metrics["update"]
        ) > 0:

            merge_state(
                source,
                config
            )

        else:

            print("[SKIP] No state changes")

        return reconcile(
            spark,
            source,
            config,
            before_count,
            metrics
        )

    finally:

        # 원래 persist한 DataFrame도 해제
        spark.catalog.uncacheTable(table) if (
            spark.catalog.isCached(table)
        ) else None

        source.unpersist()


# ==========================================
# 10. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowSilverCDCState")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    history = None

    try:

        print("SPARK_VERSION:", spark.version)

        history = (
            spark.table(HISTORY_TABLE)
            .persist()
        )

        print(
            "HISTORY_ROWS:",
            history.count()
        )

        summary = {}

        for source_table in TABLE_CONFIG:

            summary[source_table] = (
                process_table(
                    spark,
                    history,
                    source_table
                )
            )

        print(
            "\n===== CURRENT STATE SUMMARY ====="
        )

        for table, counts in summary.items():

            total, active, deleted = counts

            print(
                f"{table}: "
                f"total={total}, "
                f"active={active}, "
                f"deleted={deleted}"
            )

        print(
            "TOTAL_STATE_ROWS:",
            sum(
                row[0]
                for row in summary.values()
            )
        )

        print(
            "TOTAL_ACTIVE_ROWS:",
            sum(
                row[1]
                for row in summary.values()
            )
        )

        print(
            "TOTAL_DELETED_ROWS:",
            sum(
                row[2]
                for row in summary.values()
            )
        )

        print(
            "[SUCCESS] Silver CDC current state"
        )

    finally:

        if history is not None:

            history.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
