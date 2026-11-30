import argparse
import json
import time

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from standardize_seoul import read_events, standardize_events
from parse_event_prices import enrich_prices
from event_quality_rules import validate_events
from quarantine_events import process_quarantine
from etl_history import ETLHistory, get_latest_successful_run


TARGET_TABLE = "cultureflow.silver.events"
TASK_NAME = "bronze_to_silver"


# ==========================================
# 1. 업무 키 및 원천 해시 검증
# ==========================================

def validate_target_keys(df):

    missing_count = df.filter(
        F.col("event_key").isNull()
        | F.col("source_hash").isNull()
    ).count()

    if missing_count > 0:
        raise RuntimeError("업무 키 또는 해시 누락")

    duplicate_count = (
        df.groupBy("event_key")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count > 0:
        raise RuntimeError("업무 키 중복")

    return duplicate_count


# ==========================================
# 2. 변경 데이터 분석
# ==========================================

def analyze_changes(spark, source_df):

    target_df = spark.table(TARGET_TABLE).select(
        "event_key",
        F.col("source_hash").alias("target_hash")
    )

    changes_df = (
        source_df.join(
            target_df,
            on="event_key",
            how="left"
        )
        .withColumn(
            "operation",
            F.when(
                F.col("target_hash").isNull(),
                F.lit("INSERT")
            ).when(
                F.col("source_hash") != F.col("target_hash"),
                F.lit("UPDATE")
            ).otherwise(
                F.lit("SKIP")
            )
        )
    )

    metrics = {
        row["operation"]: row["count"]
        for row in (
            changes_df.groupBy("operation")
            .count()
            .collect()
        )
    }

    return {
        "INSERT": metrics.get("INSERT", 0),
        "UPDATE": metrics.get("UPDATE", 0),
        "SKIP": metrics.get("SKIP", 0)
    }


# ==========================================
# 3. Silver MERGE
# ==========================================

def merge_events(spark, source_df):

    target_columns = spark.table(TARGET_TABLE).columns

    source_df.select(
        *target_columns
    ).createOrReplaceTempView("source_events")

    try:

        spark.sql(f"""
            MERGE INTO {TARGET_TABLE} AS t
            USING source_events AS s
            ON t.event_key = s.event_key

            WHEN MATCHED
                AND t.source_hash <> s.source_hash
            THEN UPDATE SET *

            WHEN NOT MATCHED
            THEN INSERT *
        """)

    finally:

        spark.catalog.dropTempView("source_events")


# ==========================================
# 4. 과거 배치 실행 제어
# ==========================================

def validate_batch_order(spark, run_id):

    latest_successful_run = get_latest_successful_run(
        spark,
        task_name=TASK_NAME,
        target_table=TARGET_TABLE
    )

    latest_changed_run = (
        spark.table(TARGET_TABLE)
        .filter(F.col("source_system") == "SEOUL")
        .agg(F.max("run_id").alias("latest_run_id"))
        .first()["latest_run_id"]
    )

    candidates = [
        value
        for value in [
            latest_successful_run,
            latest_changed_run
        ]
        if value is not None
    ]

    watermark = max(candidates) if candidates else None

    print("\n===== 배치 실행 순서 검증 =====")

    print("마지막 성공 배치:", latest_successful_run)
    print("마지막 변경 배치:", latest_changed_run)
    print("현재 Watermark:", watermark)
    print("요청 배치:", run_id)

    if watermark is not None and run_id < watermark:

        raise RuntimeError(
            "STALE_BATCH: 과거 배치 실행 차단. "
            f"requested={run_id}, "
            f"watermark={watermark}"
        )

    print("[PASS] 배치 실행 순서 검증")

    return watermark


# ==========================================
# 5. 데이터 품질 검사 결과 검증
# ==========================================

def validate_input(validated_df, expected_count):

    distribution = {
        row["dq_status"]: row["count"]
        for row in (
            validated_df.groupBy("dq_status")
            .count()
            .collect()
        )
    }

    if set(distribution) - {"PASS", "WARNING", "ERROR"}:

        raise RuntimeError("정의되지 않은 DQ 상태")

    pass_count = distribution.get("PASS", 0)
    warning_count = distribution.get("WARNING", 0)
    rejected_count = distribution.get("ERROR", 0)

    valid_count = pass_count + warning_count
    input_count = valid_count + rejected_count

    if input_count != expected_count:

        raise RuntimeError(
            "Manifest와 DQ 처리 건수 불일치"
        )

    print("\n===== DQ 처리 결과 =====")

    print(f"전체 입력: {input_count:,}")
    print(f"PASS: {pass_count:,}")
    print(f"WARNING: {warning_count:,}")
    print(f"ERROR: {rejected_count:,}")
    print(f"Silver 적재 가능: {valid_count:,}")

    return {
        "input_count": input_count,
        "pass_count": pass_count,
        "warning_count": warning_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count
    }


# ==========================================
# 6. Silver 저장 결과 정합성 검증
# ==========================================

def verify_silver(
    spark,
    valid_df,
    before_count,
    metrics
):

    spark.catalog.refreshTable(TARGET_TABLE)

    result_df = spark.table(TARGET_TABLE)

    after_count = result_df.count()

    expected_count = before_count + metrics["INSERT"]

    if after_count != expected_count:

        raise RuntimeError(
            "Silver 적재 건수 불일치"
        )

    duplicate_count = validate_target_keys(result_df)

    mismatch_count = (
        valid_df.select("event_key", "source_hash")
        .exceptAll(
            result_df.select("event_key", "source_hash")
        )
        .count()
    )

    if mismatch_count > 0:

        raise RuntimeError(
            "Silver 원천 해시 불일치"
        )

    print("\n===== Silver 적재 검증 =====")

    print(f"적재 전 건수: {before_count:,}")
    print(f"예상 적재 건수: {expected_count:,}")
    print(f"실제 적재 건수: {after_count:,}")
    print(f"업무 키 중복: {duplicate_count:,}")
    print(f"원천 해시 불일치: {mismatch_count:,}")

    print("\n===== Silver 품질 상태 =====")

    result_df.groupBy("dq_status").count().show()

    return {
        "before_count": before_count,
        "expected_count": expected_count,
        "after_count": after_count,
        "duplicate_count": duplicate_count,
        "hash_mismatch_count": mismatch_count
    }


# ==========================================
# 7. Silver ETL 핵심 처리
# ==========================================

def run_etl(spark, run_id, progress=None):

    if progress is None:
        progress = {}

    started_at = datetime.now(timezone.utc)
    start_time = time.monotonic()

    raw_df = None
    validated_df = None

    try:

        print("\n===== Silver ETL 시작 =====")
        print("RUN_ID:", run_id)
        print("TARGET_TABLE:", TARGET_TABLE)

        # 7-1. 과거 배치 실행 방어

        progress["stage"] = "BATCH_ORDER"

        watermark = validate_batch_order(
            spark,
            run_id
        )

        progress["watermark_before"] = watermark

        # 7-2. Bronze 데이터 읽기

        progress["stage"] = "EXTRACT"

        raw_df, manifest = read_events(
            spark,
            run_id
        )

        raw_df = raw_df.cache()

        raw_count = raw_df.count()

        progress["bronze_file_count"] = manifest["file_count"]
        progress["input_count"] = raw_count

        if raw_count != manifest["total_rows"]:

            raise RuntimeError(
                "Bronze 원천 건수 불일치"
            )

        # 7-3. 데이터 표준화 및 요금 파싱

        progress["stage"] = "TRANSFORM"

        standard_df = standardize_events(
            raw_df,
            run_id
        )

        parsed_df = enrich_prices(standard_df)

        # 7-4. 데이터 품질 검사

        progress["stage"] = "DATA_QUALITY"

        validated_df = validate_events(
            parsed_df
        ).cache()

        validated_df.count()

        dq_metrics = validate_input(
            validated_df,
            manifest["total_rows"]
        )

        progress.update(dq_metrics)

        valid_df = validated_df.filter(
            F.col("dq_status").isin("PASS", "WARNING")
        )

        rejected_df = validated_df.filter(
            F.col("dq_status") == "ERROR"
        )

        valid_count = dq_metrics["valid_count"]
        rejected_count = dq_metrics["rejected_count"]

        validate_target_keys(valid_df)

        invalid_metadata_count = valid_df.filter(
            F.col("run_id").isNull()
            | (F.col("run_id") != run_id)
            | F.col("ingested_at").isNull()
        ).count()

        if invalid_metadata_count > 0:

            raise RuntimeError(
                "Silver 메타데이터 오류"
            )

        # 7-5. Quarantine 처리

        progress["stage"] = "QUARANTINE"

        quarantine_result = process_quarantine(
            spark,
            raw_df,
            rejected_df,
            run_id
        )

        progress["quarantine_count"] = (
            quarantine_result["saved_count"]
        )

        progress["quarantine_path"] = (
            quarantine_result["path"]
        )

        if quarantine_result["saved_count"] != rejected_count:

            raise RuntimeError(
                "Quarantine 건수 불일치"
            )

        # 7-6. 적재 전 검증

        progress["stage"] = "PRE_LOAD"

        target_df = spark.table(TARGET_TABLE)

        before_count = target_df.count()

        progress["before_count"] = before_count

        validate_target_keys(target_df)

        # 7-7. 변경 데이터 분석

        progress["stage"] = "CHANGE_DETECTION"

        metrics = analyze_changes(
            spark,
            valid_df
        )

        progress["insert_count"] = metrics["INSERT"]
        progress["update_count"] = metrics["UPDATE"]
        progress["skip_count"] = metrics["SKIP"]

        if sum(metrics.values()) != valid_count:

            raise RuntimeError(
                "MERGE 대상 건수 불일치"
            )

        print("\n===== MERGE 대상 분석 =====")

        print(f"INSERT: {metrics['INSERT']:,}")
        print(f"UPDATE: {metrics['UPDATE']:,}")
        print(f"SKIP: {metrics['SKIP']:,}")

        # 7-8. Silver 적재

        progress["stage"] = "LOAD"

        if metrics["INSERT"] + metrics["UPDATE"] > 0:

            merge_events(spark, valid_df)

            progress["merge_executed"] = True

            print("[SUCCESS] MERGE 실행 완료")

        else:

            progress["merge_executed"] = False

            print(
                "[SKIP] 변경 데이터 없음: MERGE 생략"
            )

        # 7-9. 최종 정합성 검증

        progress["stage"] = "RECONCILIATION"

        silver_result = verify_silver(
            spark,
            valid_df,
            before_count,
            metrics
        )

        progress.update(silver_result)

        if raw_count != valid_count + rejected_count:

            raise RuntimeError(
                "최종 입출력 정합성 검증 실패"
            )

        # 7-10. 실행 결과 생성

        completed_at = datetime.now(timezone.utc)

        progress["stage"] = "COMPLETED"

        report = {
            "run_id": run_id,
            "ingest_date": manifest["ingest_date"],
            "source_system": "SEOUL",
            "target_table": TARGET_TABLE,
            "status": "SUCCESS",
            "started_at": started_at.isoformat(),
            "completed_at": completed_at.isoformat(),
            "duration_seconds": round(
                time.monotonic() - start_time,
                3
            ),
            **progress
        }

        print("\n===== Silver ETL 실행 결과 =====")

        print(
            json.dumps(
                report,
                ensure_ascii=False,
                indent=2
            )
        )

        return report

    finally:

        if validated_df is not None:
            validated_df.unpersist()

        if raw_df is not None:
            raw_df.unpersist()


# ==========================================
# 8. ETL 실행 이력 연동
# ==========================================

def execute_pipeline(
    spark,
    run_id,
    pipeline_run_id=None
):

    history = ETLHistory(
        spark=spark,
        run_id=run_id,
        task_name=TASK_NAME,
        target_table=TARGET_TABLE,
        pipeline_run_id=pipeline_run_id
    )

    history.start_execution()

    progress = {}

    try:

        report = run_etl(
            spark,
            run_id,
            progress
        )

    except Exception as error:

        print("\n===== Silver ETL 실패 =====")
        print("FAILED_STAGE:", progress.get("stage"))
        print("ERROR_TYPE:", type(error).__name__)

        try:

            history.fail(
                error,
                metrics=progress
            )

        except Exception as history_error:

            print(
                "[ERROR] 실패 이력 저장 오류:",
                type(history_error).__name__
            )

        # Airflow가 Task 실패를 인식하도록
        # 기존 ETL 예외를 다시 발생시킴
        raise

    # ETL이 정상 완료된 경우에만 SUCCESS 기록
    # 이력 저장 실패를 데이터 처리 실패와 구분
    try:

        history.success(report)

    except Exception:

        print(
            "[ERROR] ETL 처리는 완료됐지만 "
            "SUCCESS 이력 저장 또는 검증에 실패했습니다."
        )

        raise

    print(
        "\n[SUCCESS] Bronze to Silver ETL "
        "및 실행 이력 저장 완료"
    )

    return report


# ==========================================
# 9. 메인 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow Silver ETL V3"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    parser.add_argument(
        "--pipeline-run-id",
        default=None
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Bronze-To-Silver-V3")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        execute_pipeline(
            spark,
            args.run_id,
            args.pipeline_run_id
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
