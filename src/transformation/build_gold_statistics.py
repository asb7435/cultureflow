import argparse
import json
import re

from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_manifest import get_ingest_date
from etl_history import ETLHistory
from etl_history import get_latest_successful_run


SOURCE_TABLE = "cultureflow.gold.event_recommendation"

REGION_TABLE = "cultureflow.gold.region_statistics"
CATEGORY_TABLE = "cultureflow.gold.category_statistics"
PRICE_TABLE = "cultureflow.gold.price_statistics"

HISTORY_TABLE = "cultureflow.ops.etl_run_history"

TASK_NAME = "build_gold_statistics"
HISTORY_TARGET = "cultureflow.gold.statistics"


# ==========================================
# 1. 선행 배치 검증
# ==========================================

def validate_batch(
    spark,
    run_id,
    pipeline_run_id,
    as_of_date
):

    latest_gold = get_latest_successful_run(
        spark,
        task_name="silver_to_gold",
        target_table=SOURCE_TABLE
    )

    latest_statistics = get_latest_successful_run(
        spark,
        task_name=TASK_NAME,
        target_table=HISTORY_TARGET
    )

    latest_silver = get_latest_successful_run(
        spark,
        task_name="bronze_to_silver",
        target_table="cultureflow.silver.events"
    )

    if latest_silver != run_id:
        raise RuntimeError(
            "최신 Silver 배치 불일치"
        )

    if latest_gold != run_id:
        raise RuntimeError(
            "Gold Watermark 불일치: "
            f"requested={run_id}, "
            f"latest_gold={latest_gold}"
        )

    if latest_statistics and run_id < latest_statistics:
        raise RuntimeError(
            "STALE_BATCH: "
            f"requested={run_id}, "
            f"latest_statistics={latest_statistics}"
        )

    spark.catalog.refreshTable(HISTORY_TABLE)

    rows = (
        spark.table(HISTORY_TABLE)
        .filter(
            (F.col("pipeline_name") == "cultureflow_seoul")
            & (F.col("source_system") == "SEOUL")
            & (F.col("task_name") == "silver_to_gold")
            & (F.col("target_table") == SOURCE_TABLE)
            & (F.col("run_id") == run_id)
            & (F.col("pipeline_run_id") == pipeline_run_id)
            & (F.col("status") == "SUCCESS")
        )
        .orderBy(F.desc("completed_at"))
        .limit(1)
        .collect()
    )

    if not rows:
        raise RuntimeError(
            "동일 파이프라인의 Gold 성공 이력 없음"
        )

    history_row = rows[0]

    history_metrics = json.loads(
        history_row["metrics_json"] or "{}"
    )

    if history_metrics.get("as_of_date") != as_of_date.isoformat():
        raise RuntimeError(
            "Gold 실행 이력 기준일 불일치"
        )

    expected_count = history_row["after_count"]

    if expected_count is None:
        raise RuntimeError(
            "Gold 실행 이력 건수 누락"
        )

    print("LATEST_SILVER:", latest_silver)
    print("LATEST_GOLD:", latest_gold)
    print("LATEST_STATISTICS:", latest_statistics)

    print("[PASS] Batch watermark validation")

    return expected_count


# ==========================================
# 2. 조건별 건수 집계
# ==========================================

def count_if(condition):

    return F.sum(
        F.when(
            condition, 1
        ).otherwise(0)
    ).cast("long")


# ==========================================
# 3. 지역 및 분류별 통계
# ==========================================

def build_event_statistics(df, dimension):

    df = df.withColumn(
        dimension,
        F.coalesce(
            F.col(dimension),
            F.lit("미분류")
        )
    )

    result = (
        df.groupBy("as_of_date", dimension)
        .agg(
            F.count("*").alias(
                "total_event_count"
            ),

            count_if(
                F.col("event_status") == "ONGOING"
            ).alias("ongoing_count"),

            count_if(
                F.col("event_status") == "UPCOMING"
            ).alias("upcoming_count"),

            count_if(
                F.col("price_type") == "FREE"
            ).alias("free_count"),

            count_if(
                F.col("price_type") == "PAID"
            ).alias("paid_count"),

            count_if(
                F.col("price_type") == "CHECK_REQUIRED"
            ).alias("check_required_count")
        )
    )

    return (
        result.withColumn(
            "free_rate",
            F.round(
                F.col("free_count")
                / F.col("total_event_count")
                * 100,
                2
            )
        )
        .withColumn(
            "refreshed_at",
            F.current_timestamp()
        )
    )


# ==========================================
# 4. 가격 통계
# ==========================================

def build_price_statistics(df):

    df = df.withColumn(
        "category",
        F.coalesce(
            F.col("category"),
            F.lit("미분류")
        )
    )

    valid_paid_price = (
        (F.col("price_type") == "PAID")
        & F.col("is_price_searchable")
        & F.col("min_price").isNotNull()
        & F.col("max_price").isNotNull()
    )

    return (
        df.groupBy("as_of_date", "category")
        .agg(
            F.count("*").alias(
                "total_event_count"
            ),

            count_if(
                F.col("price_type") == "FREE"
            ).alias("free_count"),

            count_if(
                F.col("price_type") == "PAID"
            ).alias("paid_count"),

            count_if(
                F.col("price_type") == "CHECK_REQUIRED"
            ).alias("check_required_count"),

            count_if(
                valid_paid_price
            ).alias("priced_event_count"),

            F.round(
                F.avg(
                    F.when(
                        valid_paid_price,
                        F.col("min_price")
                    )
                ),
                2
            ).alias("avg_min_price"),

            F.round(
                F.avg(
                    F.when(
                        valid_paid_price,
                        F.col("max_price")
                    )
                ),
                2
            ).alias("avg_max_price"),

            F.min(
                F.when(
                    valid_paid_price,
                    F.col("min_price")
                )
            ).alias("min_paid_price"),

            F.max(
                F.when(
                    valid_paid_price,
                    F.col("max_price")
                )
            ).alias("max_paid_price")
        )
        .withColumn(
            "refreshed_at",
            F.current_timestamp()
        )
    )


# ==========================================
# 5. 통계 데이터 품질 검증
# ==========================================

def validate_statistics(
    df,
    expected_count,
    dimension,
    as_of_date
):

    actual_count = (
        df.agg(
            F.sum(
                "total_event_count"
            ).alias("total")
        ).first()["total"] or 0
    )

    if actual_count != expected_count:
        raise RuntimeError(
            "집계 건수 불일치: "
            f"{actual_count} != {expected_count}"
        )

    duplicate_count = (
        df.groupBy(
            "as_of_date",
            dimension
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count:
        raise RuntimeError(
            "통계 업무 키 중복"
        )

    invalid = (
        F.col("as_of_date").isNull()
        | (
            F.col("as_of_date")
            != F.lit(as_of_date).cast("date")
        )
        | F.col(dimension).isNull()
        | F.col("total_event_count").isNull()
        | (F.col("total_event_count") <= 0)
        | F.col("free_count").isNull()
        | F.col("paid_count").isNull()
        | F.col("check_required_count").isNull()
        | (F.col("free_count") < 0)
        | (F.col("paid_count") < 0)
        | (F.col("check_required_count") < 0)
        | (
            F.col("total_event_count")
            != (
                F.col("free_count")
                + F.col("paid_count")
                + F.col("check_required_count")
            )
        )
    )

    if "ongoing_count" in df.columns:

        invalid = (
            invalid
            | F.col("ongoing_count").isNull()
            | F.col("upcoming_count").isNull()
            | (F.col("ongoing_count") < 0)
            | (F.col("upcoming_count") < 0)
            | (
                F.col("total_event_count")
                != (
                    F.col("ongoing_count")
                    + F.col("upcoming_count")
                )
            )
        )

    if "free_rate" in df.columns:

        invalid = (
            invalid
            | F.col("free_rate").isNull()
            | ~F.col("free_rate").between(0, 100)
        )

    if "priced_event_count" in df.columns:

        invalid = (
            invalid
            | F.col("priced_event_count").isNull()
            | (F.col("priced_event_count") < 0)
            | (
                F.col("priced_event_count")
                > F.col("paid_count")
            )
            | (
                (F.col("priced_event_count") > 0)
                & (
                    F.col("avg_min_price").isNull()
                    | F.col("avg_max_price").isNull()
                    | F.col("min_paid_price").isNull()
                    | F.col("max_paid_price").isNull()
                    | (F.col("min_paid_price") <= 0)
                    | (
                        F.col("avg_min_price")
                        > F.col("avg_max_price")
                    )
                    | (
                        F.col("min_paid_price")
                        > F.col("max_paid_price")
                    )
                )
            )
            | (
                (F.col("priced_event_count") == 0)
                & (
                    F.col("avg_min_price").isNotNull()
                    | F.col("avg_max_price").isNotNull()
                    | F.col("min_paid_price").isNotNull()
                    | F.col("max_paid_price").isNotNull()
                )
            )
        )

    invalid_count = df.filter(invalid).count()

    if invalid_count:
        raise RuntimeError(
            f"통계 품질 검증 실패: {invalid_count}"
        )

    return {
        "total_event_count": actual_count,
        "duplicate_count": duplicate_count,
        "invalid_count": invalid_count
    }


# ==========================================
# 6. 기준일별 통계 적재
# ==========================================

def save_statistics(
    spark,
    df,
    table,
    dimension,
    as_of_date,
    expected_count,
    table_metrics
):

    date_filter = (
        F.col("as_of_date")
        == F.lit(as_of_date).cast("date")
    )

    target_columns = spark.table(table).columns

    df = df.select(*target_columns).cache()

    try:

        expected_rows = df.count()

        table_metrics["expected_rows"] = expected_rows

        validate_statistics(
            df,
            expected_count,
            dimension,
            as_of_date
        )

        before_df = spark.table(table)

        table_metrics["before_rows"] = (
            before_df.filter(date_filter).count()
        )

        # 이전 날짜의 통계는 유지한다.
        df.writeTo(table).overwrite(date_filter)

        table_metrics["load_committed"] = True

        spark.catalog.refreshTable(table)

        saved_df = spark.table(table).filter(
            date_filter
        )

        saved_rows = saved_df.count()

        table_metrics["after_rows"] = saved_rows

        if expected_rows != saved_rows:
            raise RuntimeError(
                f"{table} 저장 행 수 불일치"
            )

        validation = validate_statistics(
            saved_df,
            expected_count,
            dimension,
            as_of_date
        )

        compare_columns = [
            column
            for column in target_columns
            if column != "refreshed_at"
        ]

        expected_df = df.select(
            *compare_columns
        )

        actual_df = saved_df.select(
            *compare_columns
        )

        missing_count = (
            expected_df.exceptAll(actual_df).count()
        )

        extra_count = (
            actual_df.exceptAll(expected_df).count()
        )

        table_metrics.update({
            **validation,
            "missing_count": missing_count,
            "extra_count": extra_count
        })

        if missing_count or extra_count:
            raise RuntimeError(
                f"{table} 데이터 내용 불일치"
            )

        table_metrics["status"] = "SUCCESS"

        print(f"\n===== {table} =====")

        print("EXPECTED_ROWS:", expected_rows)
        print("SAVED_ROWS:", saved_rows)

        print(
            "TOTAL_EVENT_COUNT:",
            validation["total_event_count"]
        )

        print("MISSING_COUNT:", missing_count)
        print("EXTRA_COUNT:", extra_count)

        saved_df.orderBy(
            F.desc("total_event_count")
        ).show(30, truncate=False)

        return table_metrics

    finally:

        df.unpersist()


# ==========================================
# 7. 통계 ETL 통합 실행
# ==========================================

def run_etl(
    spark,
    run_id,
    pipeline_run_id,
    as_of_date,
    metrics
):

    source_df = None

    try:

        metrics["stage"] = "BATCH_ORDER"

        expected_source_count = validate_batch(
            spark,
            run_id,
            pipeline_run_id,
            as_of_date
        )

        metrics["stage"] = "EXTRACT"

        source_df = spark.table(
            SOURCE_TABLE
        ).cache()

        source_count = source_df.count()

        metrics["input_count"] = source_count

        if source_count != expected_source_count:
            raise RuntimeError(
                "추천 마트와 성공 이력 건수 불일치"
            )

        invalid_source_count = source_df.filter(
            F.col("as_of_date").isNull()
            | (
                F.col("as_of_date")
                != F.lit(as_of_date).cast("date")
            )
            | F.col("gold_run_id").isNull()
            | (F.col("gold_run_id") != run_id)
            | F.col("event_key").isNull()
        ).count()

        if invalid_source_count:
            raise RuntimeError(
                "추천 마트 기준일 또는 배치 ID 불일치"
            )

        unique_count = (
            source_df.select("event_key")
            .distinct()
            .count()
        )

        if source_count != unique_count:
            raise RuntimeError(
                "추천 마트 업무 키 중복"
            )

        metrics["valid_count"] = source_count

        print("RUN_ID:", run_id)
        print("AS_OF_DATE:", as_of_date)
        print("SOURCE_COUNT:", source_count)

        metrics["stage"] = "TRANSFORM"

        jobs = [
            (
                REGION_TABLE,
                "district",
                build_event_statistics(
                    source_df,
                    "district"
                )
            ),
            (
                CATEGORY_TABLE,
                "category",
                build_event_statistics(
                    source_df,
                    "category"
                )
            ),
            (
                PRICE_TABLE,
                "category",
                build_price_statistics(
                    source_df
                )
            )
        ]

        metrics["tables"] = {}

        for table, dimension, df in jobs:

            metrics["stage"] = f"LOAD:{table}"

            table_metrics = {
                "status": "RUNNING",
                "load_committed": False
            }

            metrics["tables"][table] = table_metrics

            try:

                save_statistics(
                    spark,
                    df,
                    table,
                    dimension,
                    as_of_date,
                    source_count,
                    table_metrics
                )

            except Exception:

                table_metrics["status"] = "FAILED"

                raise

        metrics["before_count"] = sum(
            item["before_rows"]
            for item in metrics["tables"].values()
        )

        metrics["after_count"] = sum(
            item["after_rows"]
            for item in metrics["tables"].values()
        )

        metrics["duplicate_count"] = sum(
            item["duplicate_count"]
            for item in metrics["tables"].values()
        )

        metrics["stage"] = "COMPLETED"

        print("\n===== Gold Statistics Summary =====")

        print(json.dumps(
            metrics,
            ensure_ascii=False,
            indent=2
        ))

        return metrics

    finally:

        if source_df is not None:

            source_df.unpersist()


# ==========================================
# 8. OPS 실행 이력 관리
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
        "tables": {}
    }

    history = ETLHistory(
        spark=spark,
        run_id=run_id,
        task_name=TASK_NAME,
        target_table=HISTORY_TARGET,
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

            history.fail(error, metrics)

        except Exception as history_error:

            print(
                "[ERROR] History update failed:",
                type(history_error).__name__
            )

        raise

    history.success(metrics)

    print("[SUCCESS] Gold Statistics ETL completed")


# ==========================================
# 9. 메인 프로그램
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
        .appName("CultureFlow-Gold-Statistics")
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
