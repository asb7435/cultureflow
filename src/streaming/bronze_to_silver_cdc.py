import json

from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


BRONZE_TABLE = "cultureflow.bronze.cdc_events"

SILVER_TABLE = (
    "cultureflow.silver.cdc_change_history"
)

KEY_COLUMNS = [
    "topic",
    "kafka_partition",
    "kafka_offset"
]

PARSED_SCHEMA = T.StructType([

    T.StructField(
        "source_database", T.StringType()
    ),

    T.StructField(
        "source_table", T.StringType()
    ),

    T.StructField(
        "entity_id", T.DecimalType(20, 0)
    ),

    T.StructField(
        "operation", T.StringType()
    ),

    T.StructField(
        "is_tombstone", T.BooleanType()
    ),

    T.StructField(
        "is_snapshot", T.BooleanType()
    ),

    T.StructField(
        "before_json", T.StringType()
    ),

    T.StructField(
        "after_json", T.StringType()
    ),

    T.StructField(
        "source_file", T.StringType()
    ),

    T.StructField(
        "source_position", T.LongType()
    ),

    T.StructField(
        "source_row", T.IntegerType()
    ),

    T.StructField(
        "source_server_id", T.LongType()
    ),

    T.StructField(
        "source_event_at", T.TimestampType()
    ),

    T.StructField(
        "connector_processed_at",
        T.TimestampType()
    ),

    T.StructField(
        "dq_status", T.StringType()
    ),

    T.StructField(
        "dq_warnings",
        T.ArrayType(T.StringType())
    ),

    T.StructField(
        "parse_error", T.StringType()
    )
])


# ==========================================
# 1. 분산 CDC 파싱
# ==========================================

def parse_message(
    topic,
    raw_key,
    raw_value,
    is_tombstone
):

    from cdc_parser import (
        parse_cdc_message,
        CDCParseError
    )

    try:

        parsed = parse_cdc_message(
            topic,
            raw_key,
            raw_value,
            is_tombstone
        )

        parsed["parse_error"] = None

        return parsed

    except (
        CDCParseError,
        ValueError,
        TypeError,
        OverflowError
    ) as error:

        result = {
            field.name: None
            for field in PARSED_SCHEMA.fields
        }

        result["parse_error"] = str(error)[:500]

        result["dq_status"] = "ERROR"

        return result


parse_cdc_udf = F.udf(
    parse_message,
    PARSED_SCHEMA
)


# ==========================================
# 2. Bronze 데이터 읽기
# ==========================================

def load_bronze(spark):

    spark.catalog.refreshTable(
        BRONZE_TABLE
    )

    return spark.table(
        BRONZE_TABLE
    )


# ==========================================
# 3. Silver 데이터 변환
# ==========================================

def transform_cdc(bronze):

    parsed = bronze.withColumn(
        "parsed",
        parse_cdc_udf(
            F.col("topic"),
            F.col("raw_key"),
            F.col("raw_value"),
            F.col("is_tombstone")
        )
    )

    return parsed.select(

        *KEY_COLUMNS,

        F.col("parsed.source_database"),

        F.col("parsed.source_table"),

        F.col("parsed.entity_id"),

        F.col("parsed.operation"),

        F.col("parsed.is_tombstone"),

        F.col("parsed.is_snapshot"),

        F.col("parsed.before_json"),

        F.col("parsed.after_json"),

        F.col("parsed.source_file"),

        F.col("parsed.source_position"),

        F.col("parsed.source_row"),

        F.col("parsed.source_server_id"),

        F.col("parsed.source_event_at"),

        F.col(
            "parsed.connector_processed_at"
        ),

        F.col("kafka_timestamp"),

        F.col("parsed.dq_status"),

        F.col("parsed.dq_warnings"),

        F.col("ingested_at").alias(
            "bronze_ingested_at"
        ),

        F.current_timestamp().alias(
            "silver_processed_at"
        ),

        F.col("parsed.parse_error")
    )


# ==========================================
# 4. Key 정합성 검증
# ==========================================

def validate_keys(df, label):

    invalid = df.filter(

        F.col("topic").isNull()

        | F.col("kafka_partition").isNull()

        | F.col("kafka_offset").isNull()

        | (F.col("kafka_partition") < 0)

        | (F.col("kafka_offset") < 0)

    ).count()

    if invalid:

        raise RuntimeError(
            f"{label}_INVALID_KEYS: {invalid}"
        )

    duplicates = (
        df.groupBy(*KEY_COLUMNS)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates:

        raise RuntimeError(
            f"{label}_DUPLICATE_KEYS: "
            f"{duplicates}"
        )


# ==========================================
# 5. 데이터 품질 검증
# ==========================================

def validate_parsed(source, target_schema):

    validate_keys(source, "SOURCE")

    error_count = source.filter(

        F.col("parse_error").isNotNull()

        | (F.col("dq_status") == "ERROR")

    ).count()

    if error_count:

        source.filter(

            F.col("parse_error").isNotNull()

            | (F.col("dq_status") == "ERROR")

        ).select(

            *KEY_COLUMNS,

            "parse_error"

        ).show(
            20,
            truncate=False
        )

        raise RuntimeError(
            f"CDC_PARSE_ERRORS: {error_count}"
        )

    for field in target_schema.fields:

        if not field.nullable:

            invalid = source.filter(
                F.col(field.name).isNull()
            ).count()

            if invalid:

                raise RuntimeError(
                    "REQUIRED_COLUMN_NULL: "
                    f"{field.name}={invalid}"
                )

    invalid_status = source.filter(

        ~F.col("dq_status").isin(
            "PASS", "WARNING"
        )

        | ~F.col("operation").isin(
            "INSERT",
            "UPDATE",
            "DELETE",
            "SNAPSHOT",
            "TOMBSTONE"
        )

        | (
            F.col("is_tombstone")
            != (
                F.col("operation")
                == "TOMBSTONE"
            )
        )

    ).count()

    if invalid_status:

        raise RuntimeError(
            "INVALID_CDC_STATUS: "
            f"{invalid_status}"
        )

    print("[PASS] Parsed data quality")


# ==========================================
# 6. 스키마 정합성
# ==========================================

def align_schema(source, target):

    schema = target.schema

    aligned = source.select(
        *[
            F.col(field.name)
            for field in schema.fields
        ]
    )

    actual_types = [
        (
            field.name,
            field.dataType.simpleString()
        )
        for field in aligned.schema.fields
    ]

    expected_types = [
        (
            field.name,
            field.dataType.simpleString()
        )
        for field in schema.fields
    ]

    assert actual_types == expected_types

    print(
        "SCHEMA_COLUMNS:",
        len(actual_types)
    )

    print("[PASS] Silver schema alignment")

    return aligned


# ==========================================
# 7. 신규 및 재처리 데이터 분류
# ==========================================

def analyze_changes(source, target):

    compare_columns = [
        column
        for column in source.columns
        if column not in KEY_COLUMNS
        and column != "silver_processed_at"
    ]

    matched = source.alias("s").join(

        target.alias("t"),

        [
            F.col(f"s.{column}")
            == F.col(f"t.{column}")
            for column in KEY_COLUMNS
        ],

        "inner"
    )

    same_data = F.lit(True)

    for column in compare_columns:

        same_data = same_data & (

            F.col(f"s.{column}")
            .eqNullSafe(
                F.col(f"t.{column}")
            )
        )

    conflicts = matched.filter(
        ~same_data
    ).count()

    if conflicts:

        raise RuntimeError(
            f"SILVER_HISTORY_CONFLICT: {conflicts}"
        )

    skip_count = matched.count()

    insert_count = (
        source.select(*KEY_COLUMNS)
        .join(
            target.select(*KEY_COLUMNS),
            KEY_COLUMNS,
            "left_anti"
        )
        .count()
    )

    return insert_count, skip_count


# ==========================================
# 8. Silver MERGE
# ==========================================

def merge_history(source):

    spark = source.sparkSession

    view = "silver_cdc_" + uuid4().hex

    source.createOrReplaceTempView(view)

    try:

        spark.sql(f"""

            MERGE INTO {SILVER_TABLE} AS t

            USING {view} AS s

            ON t.topic = s.topic

            AND t.kafka_partition =
                s.kafka_partition

            AND t.kafka_offset =
                s.kafka_offset

            WHEN NOT MATCHED THEN
                INSERT *

        """)

    finally:

        spark.catalog.dropTempView(view)

    print("[PASS] Silver history MERGE")


# ==========================================
# 9. 적재 후 정합성 검증
# ==========================================

def reconcile(
    spark,
    source,
    before_count,
    insert_count
):

    spark.catalog.refreshTable(
        SILVER_TABLE
    )

    target = spark.table(
        SILVER_TABLE
    )

    validate_keys(target, "TARGET")

    after_count = target.count()

    assert after_count == (
        before_count + insert_count
    ), after_count

    columns = [
        column
        for column in source.columns
        if column != "silver_processed_at"
    ]

    missing = (

        source.select(*columns)

        .exceptAll(
            target.select(*columns)
        )

        .count()
    )

    assert missing == 0, missing

    print("BEFORE_COUNT:", before_count)

    print("AFTER_COUNT:", after_count)

    print("DUPLICATE_KEYS: 0")

    print("MISSING_RECORDS: 0")

    print("[PASS] Silver history reconciliation")

    return target


# ==========================================
# 10. Timestamp 저장 정합성 검증
# ==========================================

def validate_timestamps(spark):

    rows = spark.sql(f"""

        SELECT

            entity_id,

            unix_millis(
                source_event_at
            ) AS source_epoch_ms

        FROM {SILVER_TABLE}

        WHERE source_table = 'users'

          AND kafka_partition = 0

          AND kafka_offset = 0

    """).collect()

    assert len(rows) == 1

    assert int(rows[0]["entity_id"]) == 1

    assert (
        rows[0]["source_epoch_ms"]
        == 1795892522000
    )

    print(
        "[PASS] Source timestamp epoch preserved"
    )


# ==========================================
# 11. 최종 통계
# ==========================================

def print_summary(target):

    print("\n===== SILVER CDC OPERATIONS =====")

    (
        target.groupBy(
            "source_table",
            "operation"
        )
        .count()
        .orderBy(
            "source_table",
            "operation"
        )
        .show(truncate=False)
    )

    print("\n===== SILVER CDC QUALITY =====")

    (
        target.groupBy("dq_status")
        .count()
        .orderBy("dq_status")
        .show(truncate=False)
    )

    print("\n===== SILVER CDC SUMMARY =====")

    print("TOTAL_ROWS:", target.count())

    print(
        "CHANGE_EVENTS:",
        target.filter(
            ~F.col("is_tombstone")
        ).count()
    )

    print(
        "TOMBSTONES:",
        target.filter(
            F.col("is_tombstone")
        ).count()
    )

    print(
        "DQ_PASS:",
        target.filter(
            F.col("dq_status") == "PASS"
        ).count()
    )

    print(
        "DQ_WARNING:",
        target.filter(
            F.col("dq_status") == "WARNING"
        ).count()
    )


# ==========================================
# 12. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowBronzeToSilverCDC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    parsed = None

    try:

        print("SPARK_VERSION:", spark.version)

        print(
            "SESSION_TIMEZONE:",
            spark.conf.get(
                "spark.sql.session.timeZone"
            )
        )

        spark.catalog.refreshTable(
            SILVER_TABLE
        )

        target = spark.table(
            SILVER_TABLE
        )

        before_count = target.count()

        validate_keys(target, "TARGET")

        bronze = load_bronze(spark)

        input_count = bronze.count()

        print("INPUT_COUNT:", input_count)

        parsed = transform_cdc(
            bronze
        ).persist()

        parsed_count = parsed.count()

        assert parsed_count == input_count

        print("PARSED_COUNT:", parsed_count)

        validate_parsed(
            parsed,
            target.schema
        )

        source = align_schema(
            parsed,
            target
        )

        insert_count, skip_count = (
            analyze_changes(
                source,
                target
            )
        )

        assert (
            insert_count + skip_count
            == input_count
        )

        print("INSERT_COUNT:", insert_count)

        print("SKIP_COUNT:", skip_count)

        if insert_count:

            merge_history(source)

        else:

            print("[SKIP] No new CDC history")

        result = reconcile(

            spark,

            source,

            before_count,

            insert_count
        )

        validate_timestamps(spark)

        print_summary(result)

        print("[SUCCESS] Bronze to Silver CDC")

    finally:

        if parsed is not None:

            parsed.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
