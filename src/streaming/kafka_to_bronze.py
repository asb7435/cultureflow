import argparse
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TABLE_NAME = "cultureflow.bronze.cdc_events"

CHECKPOINT_PATH = (
    "s3a://checkpoints/cdc/kafka_to_bronze/v1/"
)

TOPICS = [
    "cultureflow.cultureflow_app.users",
    "cultureflow.cultureflow_app.favorites",
    "cultureflow.cultureflow_app.user_events"
]

KEY_COLUMNS = [
    "topic",
    "kafka_partition",
    "kafka_offset"
]

PAYLOAD_COLUMNS = [
    "kafka_timestamp",
    "kafka_timestamp_type",
    "raw_key",
    "raw_value",
    "is_tombstone"
]

TARGET_COLUMNS = (
    KEY_COLUMNS
    + PAYLOAD_COLUMNS
    + ["micro_batch_id", "ingested_at"]
)


# ==========================================
# 1. Kafka Streaming Source
# ==========================================

def read_kafka(spark):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:9092"
        )
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "10000")
        .load()
    )


def transform_events(source):

    return source.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias(
            "kafka_timestamp_type"
        ),
        F.col("key").alias("raw_key"),
        F.col("value").alias("raw_value"),
        F.col("value").isNull().alias("is_tombstone")
    )


# ==========================================
# 2. 데이터 품질 검증
# ==========================================

def validate_unique_keys(df, label):

    invalid = df.filter(
        F.col("topic").isNull()
        | (~F.col("topic").isin(TOPICS))
        | F.col("kafka_partition").isNull()
        | (F.col("kafka_partition") < 0)
        | F.col("kafka_offset").isNull()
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
            f"{label}_DUPLICATE_OFFSETS: {duplicates}"
        )


def validate_input(source):

    validate_unique_keys(source, "SOURCE")

    invalid = source.filter(
        F.col("raw_key").isNull()
        | F.col("is_tombstone").isNull()
        | (
            F.col("is_tombstone")
            != F.col("raw_value").isNull()
        )
    ).count()

    if invalid:
        raise RuntimeError(
            f"INVALID_CDC_RECORDS: {invalid}"
        )


# ==========================================
# 3. 변경 데이터 분류
# ==========================================

def analyze_changes(source, target):

    matched = source.alias("s").join(
        target.alias("t"),
        [
            F.col(f"s.{key}") == F.col(f"t.{key}")
            for key in KEY_COLUMNS
        ],
        "inner"
    )

    same_payload = F.lit(True)

    for column in PAYLOAD_COLUMNS:

        same_payload = same_payload & (
            F.col(f"s.{column}").eqNullSafe(
                F.col(f"t.{column}")
            )
        )

    conflicts = matched.filter(
        ~same_payload
    ).count()

    if conflicts:
        raise RuntimeError(
            f"OFFSET_PAYLOAD_CONFLICT: {conflicts}"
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
# 4. Iceberg MERGE
# ==========================================

def merge_events(source):

    # 반드시 DataFrame의 SparkSession 사용
    spark = source.sparkSession

    view_name = "cdc_source_" + uuid4().hex

    source.select(
        *TARGET_COLUMNS
    ).createOrReplaceTempView(view_name)

    try:

        if not spark.catalog.tableExists(view_name):

            raise RuntimeError(
                "TEMP_VIEW_NOT_VISIBLE"
            )

        print("[PASS] Temporary view session scope")

        spark.sql(f"""
            MERGE INTO {TABLE_NAME} AS t

            USING {view_name} AS s

            ON  t.topic = s.topic
            AND t.kafka_partition = s.kafka_partition
            AND t.kafka_offset = s.kafka_offset

            WHEN NOT MATCHED THEN
                INSERT *
        """)

    finally:

        spark.catalog.dropTempView(view_name)


# ==========================================
# 5. 적재 후 정합성 검증
# ==========================================

def reconcile(
    source,
    before_count,
    insert_count
):

    spark = source.sparkSession

    spark.catalog.refreshTable(TABLE_NAME)

    target = spark.table(TABLE_NAME)

    after_count = target.count()

    expected_count = before_count + insert_count

    if after_count != expected_count:

        raise RuntimeError(
            "ROW_COUNT_MISMATCH: "
            f"expected={expected_count}, "
            f"actual={after_count}"
        )

    validate_unique_keys(target, "TARGET")

    compare_columns = (
        KEY_COLUMNS + PAYLOAD_COLUMNS
    )

    missing = (
        source.select(*compare_columns)
        .exceptAll(
            target.select(*compare_columns)
        )
        .count()
    )

    if missing:
        raise RuntimeError(
            f"MISSING_OR_CHANGED_RECORDS: {missing}"
        )

    return after_count


# ==========================================
# 6. Micro-Batch 처리
# ==========================================

def process_micro_batch(batch_df, batch_id):

    # Streaming DataFrame의 Session 사용
    spark = batch_df.sparkSession

    source = (
        batch_df
        .withColumn(
            "micro_batch_id",
            F.lit(batch_id).cast("long")
        )
        .withColumn(
            "ingested_at",
            F.current_timestamp()
        )
        .select(*TARGET_COLUMNS)
        .persist()
    )

    try:

        input_count = source.count()

        print(
            f"[BATCH] id={batch_id}",
            f"input={input_count}"
        )

        if input_count == 0:

            print("[SKIP] Empty micro-batch")

            return

        validate_input(source)

        print("[PASS] Input validation")

        spark.catalog.refreshTable(TABLE_NAME)

        target = spark.table(TABLE_NAME)

        before_count = target.count()

        validate_unique_keys(target, "TARGET")

        insert_count, skip_count = analyze_changes(
            source,
            target
        )

        if insert_count + skip_count != input_count:

            raise RuntimeError(
                "CHANGE_COUNT_MISMATCH"
            )

        print("INSERT_COUNT:", insert_count)
        print("SKIP_COUNT:", skip_count)

        if insert_count:

            merge_events(source)

            print("[PASS] Iceberg MERGE")

        else:

            print("[SKIP] No new offsets")

        after_count = reconcile(
            source,
            before_count,
            insert_count
        )

        tombstone_count = source.filter(
            F.col("is_tombstone")
        ).count()

        print("BEFORE_COUNT:", before_count)
        print("AFTER_COUNT:", after_count)
        print("BATCH_TOMBSTONES:", tombstone_count)

        print("[PASS] Batch reconciliation")

    finally:

        source.unpersist()


# ==========================================
# 7. 최종 통계
# ==========================================

def print_summary(spark):

    spark.catalog.refreshTable(TABLE_NAME)

    target = spark.table(TABLE_NAME)

    validate_unique_keys(target, "TARGET")

    print("\n===== BRONZE CDC SUMMARY =====")

    (
        target.groupBy("topic")
        .agg(
            F.count("*").alias("messages"),
            F.sum(
                F.col("is_tombstone").cast("long")
            ).alias("tombstones"),
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset")
        )
        .orderBy("topic")
        .show(truncate=False)
    )

    print("TOTAL_ROWS:", target.count())
    print("DUPLICATE_OFFSETS: 0")
    print("CHECKPOINT:", CHECKPOINT_PATH)

    print("[SUCCESS] Kafka to Bronze ETL V2")


# ==========================================
# 8. Streaming 실행
# ==========================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["available-now", "continuous"],
        default="available-now"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CultureFlowKafkaToBronzeV2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    query = None

    try:

        print("SPARK_VERSION:", spark.version)
        print("EXECUTION_MODE:", args.mode)
        print("CHECKPOINT:", CHECKPOINT_PATH)

        events = transform_events(
            read_kafka(spark)
        )

        writer = (
            events.writeStream
            .queryName("cultureflow_kafka_to_bronze")
            .foreachBatch(process_micro_batch)
            .option(
                "checkpointLocation",
                CHECKPOINT_PATH
            )
            .outputMode("append")
        )

        if args.mode == "available-now":

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime="30 seconds"
            )

        query = writer.start()

        if args.mode == "available-now":

            if not query.awaitTermination(300):

                raise TimeoutError(
                    "Streaming ETL timeout"
                )

        else:

            query.awaitTermination()

        if query.exception() is not None:

            raise RuntimeError(
                str(query.exception())
            )

        print_summary(spark)

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()


if __name__ == "__main__":

    main()
