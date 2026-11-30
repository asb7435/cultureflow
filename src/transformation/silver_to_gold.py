import argparse
import re

from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_manifest import get_ingest_date

from etl_history import (
    ETLHistory,
    get_latest_successful_run
)


SOURCE_TABLE = "cultureflow.silver.events"

TARGET_TABLE = (
    "cultureflow.gold.event_recommendation"
)

HISTORY_TABLE = "cultureflow.ops.etl_run_history"

TASK_NAME = "silver_to_gold"


# ==========================================
# 1. 배치 실행 순서 검증
# ==========================================

def validate_batch(spark, run_id, pipeline_run_id):

    latest_silver = get_latest_successful_run(
        spark,
        task_name="bronze_to_silver",
        target_table=SOURCE_TABLE
    )

    latest_gold = get_latest_successful_run(
        spark,
        task_name=TASK_NAME,
        target_table=TARGET_TABLE
    )

    if latest_silver != run_id:

        raise RuntimeError(
            "Silver Watermark 불일치: "
            f"requested={run_id}, "
            f"latest_silver={latest_silver}"
        )

    if latest_gold and run_id < latest_gold:

        raise RuntimeError(
            "STALE_BATCH: "
            f"requested={run_id}, "
            f"latest_gold={latest_gold}"
        )

    spark.catalog.refreshTable(HISTORY_TABLE)

    successful_silver_count = (
        spark.table(HISTORY_TABLE)
        .filter(
            (F.col("pipeline_name") == "cultureflow_seoul")
            & (F.col("source_system") == "SEOUL")
            & (F.col("task_name") == "bronze_to_silver")
            & (F.col("target_table") == SOURCE_TABLE)
            & (F.col("run_id") == run_id)
            & (
                F.col("pipeline_run_id")
                == pipeline_run_id
            )
            & (F.col("status") == "SUCCESS")
        )
        .count()
    )

    if successful_silver_count == 0:

        raise RuntimeError(
            "동일 파이프라인의 Silver 성공 이력 없음"
        )

    print("LATEST_SILVER:", latest_silver)
    print("LATEST_GOLD:", latest_gold)
    print("[PASS] Batch watermark validation")


# ==========================================
# 2. 추천 마트 생성
# ==========================================

def build_recommendation(
    df,
    as_of_date,
    run_id
):

    base_date = F.lit(as_of_date).cast("date")

    df = df.filter(
        F.col("end_date") >= base_date
    )

    df = (
        df.withColumn(
            "event_status",
            F.when(
                F.col("start_date") > base_date,
                F.lit("UPCOMING")
            ).otherwise(
                F.lit("ONGOING")
            )
        )
        .withColumn(
            "days_until_start",
            F.datediff("start_date", base_date)
        )
        .withColumn(
            "days_until_end",
            F.datediff("end_date", base_date)
        )
    )

    df = df.withColumn(
        "price_type",
        F.when(
            F.col("price_parse_status") == "FREE",
            F.lit("FREE")
        ).when(
            (F.col("price_parse_status") == "SUCCESS")
            & (F.col("min_price") > 0),
            F.lit("PAID")
        ).otherwise(
            F.lit("CHECK_REQUIRED")
        )
    )

    df = df.withColumn(
        "is_price_searchable",
        F.coalesce(
            F.col("price_parse_status").isin(
                "FREE", "SUCCESS"
            )
            & F.col("min_price").isNotNull()
            & F.col("max_price").isNotNull(),
            F.lit(False)
        )
    )

    df = df.withColumn(
        "is_location_available",
        F.coalesce(
            F.col("latitude").between(-90, 90)
            & F.col("longitude").between(-180, 180)
            & ~(
                (F.col("latitude") == 0)
                & (F.col("longitude") == 0)
            ),
            F.lit(False)
        )
    )

    def labeled(label, column):

        return F.when(
            F.col(column).isNotNull(),
            F.concat(
                F.lit(label + ": "),
                F.col(column).cast("string")
            )
        )

    df = df.withColumn(
        "search_text",
        F.concat_ws(
            "\n",
            labeled("행사명", "title"),
            labeled("분류", "category"),
            labeled("지역", "district"),
            labeled("장소", "venue"),
            labeled("주최기관", "organization"),
            labeled("시작일", "start_date"),
            labeled("종료일", "end_date"),
            labeled("관람대상", "target_audience"),
            labeled("요금", "fee_text"),
            labeled("출연진", "performers"),
            labeled("프로그램", "program"),
            labeled("행사설명", "description")
        )
    )

    return (
        df.withColumn("as_of_date", base_date)
        .withColumn(
            "gold_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "refreshed_at",
            F.current_timestamp()
        )
    )


# ==========================================
# 3. 추천 마트 품질 검증
# ==========================================

def validate_recommendation(
    df,
    run_id,
    as_of_date
):

    duplicate_count = (
        df.groupBy("event_key")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count > 0:

        raise RuntimeError(
            "Gold 업무 키 중복"
        )

    invalid_count = df.filter(
        F.col("event_key").isNull()
        | F.col("title").isNull()
        | F.col("start_date").isNull()
        | F.col("end_date").isNull()
        | (F.col("days_until_end") < 0)
        | F.col("search_text").isNull()
        | (
            F.length(F.trim("search_text")) == 0
        )
        | ~F.col("event_status").isin(
            "ONGOING", "UPCOMING"
        )
        | F.col("event_status").isNull()
        | ~F.col("price_type").isin(
            "FREE", "PAID", "CHECK_REQUIRED"
        )
        | F.col("price_type").isNull()
        | F.col("gold_run_id").isNull()
        | (
            F.col("gold_run_id") != run_id
        )
        | F.col("as_of_date").isNull()
        | (
            F.col("as_of_date")
            != F.lit(as_of_date).cast("date")
        )
    ).count()

    if invalid_count > 0:

        raise RuntimeError(
            f"Gold 품질 검증 실패: {invalid_count}"
        )

    return duplicate_count


# ==========================================
# 4. Silver → Gold ETL
# ==========================================

def run_etl(
    spark,
    run_id,
    pipeline_run_id,
    as_of_date,
    metrics
):

    silver_df = None
    gold_df = None

    try:

        metrics["stage"] = "BATCH_ORDER"

        validate_batch(
            spark,
            run_id,
            pipeline_run_id
        )

        metrics["stage"] = "EXTRACT"

        silver_df = spark.table(
            SOURCE_TABLE
        ).cache()

        silver_count = silver_df.count()

        metrics["input_count"] = silver_count

        metrics["before_count"] = (
            spark.table(TARGET_TABLE).count()
        )

        metrics["stage"] = "TRANSFORM"

        gold_df = build_recommendation(
            silver_df,
            as_of_date,
            run_id
        )

        target_columns = spark.table(
            TARGET_TABLE
        ).columns

        gold_df = gold_df.select(
            *target_columns
        ).cache()

        expected_count = gold_df.count()

        metrics["valid_count"] = expected_count

        metrics["expired_count"] = (
            silver_count - expected_count
        )

        metrics["stage"] = "DATA_QUALITY"

        metrics["duplicate_count"] = (
            validate_recommendation(
                gold_df,
                run_id,
                as_of_date
            )
        )

        metrics["stage"] = "LOAD"

        (
            gold_df.writeTo(TARGET_TABLE)
            .overwrite(F.lit(True))
        )

        metrics["load_committed"] = True

        metrics["stage"] = "RECONCILIATION"

        spark.catalog.refreshTable(TARGET_TABLE)

        saved_df = spark.table(TARGET_TABLE)

        actual_count = saved_df.count()

        metrics["after_count"] = actual_count

        if expected_count != actual_count:

            raise RuntimeError(
                "Gold 적재 건수 불일치"
            )

        validate_recommendation(
            saved_df,
            run_id,
            as_of_date
        )

        compare_columns = [
            column
            for column in target_columns
            if column != "refreshed_at"
        ]

        expected_df = gold_df.select(
            *compare_columns
        )

        actual_df = saved_df.select(
            *compare_columns
        )

        missing_count = (
            expected_df
            .exceptAll(actual_df)
            .count()
        )

        extra_count = (
            actual_df
            .exceptAll(expected_df)
            .count()
        )

        metrics["missing_count"] = missing_count
        metrics["extra_count"] = extra_count

        if missing_count or extra_count:

            raise RuntimeError(
                "Gold 데이터 내용 불일치"
            )

        metrics["event_status_distribution"] = {
            row["event_status"]: row["count"]
            for row in saved_df.groupBy(
                "event_status"
            ).count().collect()
        }

        metrics["price_type_distribution"] = {
            row["price_type"]: row["count"]
            for row in saved_df.groupBy(
                "price_type"
            ).count().collect()
        }

        metrics["stage"] = "COMPLETED"

        print("\n===== Gold ETL 검증 =====")

        print("RUN_ID:", run_id)
        print("AS_OF_DATE:", as_of_date)
        print("SILVER_COUNT:", silver_count)
        print("EXPIRED_COUNT:", metrics["expired_count"])
        print("GOLD_COUNT:", actual_count)
        print("MISSING_COUNT:", missing_count)
        print("EXTRA_COUNT:", extra_count)

        saved_df.groupBy(
            "event_status"
        ).count().show()

        saved_df.groupBy(
            "price_type"
        ).count().show()

        return metrics

    finally:

        if gold_df is not None:
            gold_df.unpersist()

        if silver_df is not None:
            silver_df.unpersist()


# ==========================================
# 5. 실행 이력 연동
# ==========================================

def execute_pipeline(
    spark,
    run_id,
    pipeline_run_id,
    as_of_date
):

    metrics = {
        "stage": "INITIALIZE",
        "as_of_date": as_of_date.isoformat(),
        "load_committed": False
    }

    history = ETLHistory(
        spark=spark,
        run_id=run_id,
        task_name=TASK_NAME,
        target_table=TARGET_TABLE,
        pipeline_run_id=pipeline_run_id
    )

    history.start_execution()

    try:

        run_etl(
            spark,
            run_id,
            pipeline_run_id,
            as_of_date,
            metrics
        )

    except Exception as error:

        try:

            history.fail(
                error,
                metrics
            )

        except Exception as history_error:

            print(
                "[ERROR] History update failed:",
                type(history_error).__name__
            )

        raise

    history.success(metrics)

    print("[SUCCESS] Silver to Gold ETL completed")


# ==========================================
# 6. 메인 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-id",
        required=True
    )

    parser.add_argument(
        "--pipeline-run-id",
        required=True
    )

    parser.add_argument(
        "--as-of-date",
        required=True,
        type=date.fromisoformat
    )

    args = parser.parse_args()

    if not re.fullmatch(
        r"\d{8}T\d{12}Z",
        args.run_id
    ):

        parser.error("잘못된 run_id 형식")

    datetime.strptime(
        args.run_id,
        "%Y%m%dT%H%M%S%fZ"
    )

    expected_date = date.fromisoformat(
        get_ingest_date(args.run_id)
    )

    if args.as_of_date != expected_date:

        parser.error(
            "as_of_date와 ingest_date 불일치"
        )

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Silver-To-Gold")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        execute_pipeline(
            spark,
            args.run_id,
            args.pipeline_run_id,
            args.as_of_date
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
