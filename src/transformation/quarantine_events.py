
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_manifest import get_ingest_date

from standardize_seoul import (
    read_events,
    standardize_events,
    source_hash_expression
)

from parse_event_prices import enrich_prices
from event_quality_rules import validate_events


QUARANTINE_ROOT = (
    "s3a://quarantine/seoul/cultural_events"
)


# ==========================================
# 1. 동적 Quarantine 경로 생성
# ==========================================

def get_quarantine_path(run_id):

    ingest_date = get_ingest_date(run_id)

    return (
        f"{QUARANTINE_ROOT}/"
        f"ingest_date={ingest_date}/"
        f"run_id={run_id}/"
    )


# ==========================================
# 2. 원천 레코드 보존
# ==========================================

def build_raw_records(raw_df):

    return (
        raw_df.select(

            source_hash_expression(
                raw_df.columns
            ).alias("source_hash"),

            F.to_json(
                F.struct(
                    *[
                        F.col(c)
                        for c in sorted(raw_df.columns)
                    ]
                ),
                {"ignoreNullFields": "false"}
            ).alias("raw_record")

        )
        .dropDuplicates(["source_hash"])
    )


# ==========================================
# 3. 격리 데이터 생성
# ==========================================

def build_quarantine(raw_df, rejected_df):

    raw_records = build_raw_records(
        raw_df
    )

    return (
        rejected_df.join(
            raw_records,
            on="source_hash",
            how="left"
        )
        .withColumn(
            "quarantined_at",
            F.current_timestamp()
        )
    )


# ==========================================
# 4. 격리 데이터 저장
# ==========================================

def write_quarantine(df, path):

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(path)
    )


# ==========================================
# 5. 저장 결과 검증
# ==========================================

def verify_quarantine(
    rejected_df,
    saved_df,
    expected_count,
    run_id
):

    actual_count = saved_df.count()

    if actual_count != expected_count:

        raise RuntimeError(
            "Quarantine 저장 건수 불일치"
        )

    missing_raw_count = saved_df.filter(
        F.col("raw_record").isNull()
    ).count()

    if missing_raw_count > 0:

        raise RuntimeError(
            "격리 데이터 원천 레코드 누락"
        )

    invalid_run_count = saved_df.filter(
        F.col("run_id").isNull()
        | (F.col("run_id") != run_id)
    ).count()

    if invalid_run_count > 0:

        raise RuntimeError(
            "Quarantine 배치 ID 불일치"
        )

    invalid_status_count = saved_df.filter(
        F.col("dq_status").isNull()
        | (F.col("dq_status") != "ERROR")
    ).count()

    if invalid_status_count > 0:

        raise RuntimeError(
            "Quarantine 품질 상태 오류"
        )

    compare_columns = [
        "event_key",
        "source_hash",
        "dq_errors",
        "dq_warnings"
    ]

    expected = rejected_df.select(
        *compare_columns
    )

    actual = saved_df.select(
        *compare_columns
    )

    if (
        expected.exceptAll(actual).count() > 0
        or actual.exceptAll(expected).count() > 0
    ):

        raise RuntimeError(
            "Quarantine 레코드 불일치"
        )

    return actual_count


# ==========================================
# 6. Quarantine 통합 처리 함수
# ==========================================

def process_quarantine(
    spark,
    raw_df,
    rejected_df,
    run_id
):

    path = get_quarantine_path(
        run_id
    )

    rejected_count = rejected_df.count()

    quarantine_df = build_quarantine(
        raw_df,
        rejected_df
    ).cache()

    try:

        quarantine_count = quarantine_df.count()

        if quarantine_count != rejected_count:

            raise RuntimeError(
                "Quarantine JOIN 건수 불일치"
            )

        missing_raw_count = quarantine_df.filter(
            F.col("raw_record").isNull()
        ).count()

        if missing_raw_count > 0:

            raise RuntimeError(
                "원천 레코드 연결 실패"
            )

        # 오류 데이터 저장
        write_quarantine(
            quarantine_df,
            path
        )

        # 저장된 Parquet 재조회
        saved_df = spark.read.parquet(
            path
        )

        saved_count = verify_quarantine(
            rejected_df,
            saved_df,
            rejected_count,
            run_id
        )

        print("\n===== Quarantine 적재 검증 =====")

        print("RUN_ID:", run_id)

        print(
            f"격리 대상: {rejected_count:,}"
        )

        print(
            f"저장 대상: {quarantine_count:,}"
        )

        print(
            f"실제 저장: {saved_count:,}"
        )

        print(
            f"원천 레코드 누락: {missing_raw_count:,}"
        )

        print("저장 경로:", path)

        print("\n===== 격리 오류 유형 =====")

        (
            saved_df.select(
                F.explode("dq_errors").alias(
                    "rule_id"
                )
            )
            .groupBy("rule_id")
            .count()
            .orderBy("rule_id")
            .show()
        )

        print("\n===== 격리 데이터 샘플 =====")

        saved_df.select(
            "event_key",
            "start_date",
            "end_date",
            "dq_errors",
            "run_id",
            "quarantined_at"
        ).show(5, truncate=False)

        print(
            "[SUCCESS] Quarantine 적재 완료"
        )

        return {
            "run_id": run_id,
            "rejected_count": rejected_count,
            "saved_count": saved_count,
            "path": path
        }

    finally:

        quarantine_df.unpersist()


# ==========================================
# 7. 독립 실행용 테스트 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow Quarantine V2"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Quarantine-V2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    raw_df = None
    validated_df = None

    try:

        # Bronze 원천 읽기
        raw_df, manifest = read_events(
            spark,
            args.run_id
        )

        raw_df = raw_df.cache()

        input_count = raw_df.count()

        # 표준화
        standard_df = standardize_events(
            raw_df,
            args.run_id
        )

        # 요금 파싱
        parsed_df = enrich_prices(
            standard_df
        )

        # 품질 검사
        validated_df = validate_events(
            parsed_df
        ).cache()

        validated_count = validated_df.count()

        if (
            input_count != validated_count
            or input_count != manifest["total_rows"]
        ):

            raise RuntimeError(
                "DQ 처리 건수 불일치"
            )

        # ERROR 데이터만 격리
        rejected_df = validated_df.filter(
            F.col("dq_status") == "ERROR"
        )

        print("\n===== DQ 상태별 분포 =====")

        validated_df.groupBy(
            "dq_status"
        ).count().show()

        # 통합 처리 함수 호출
        result = process_quarantine(
            spark,
            raw_df,
            rejected_df,
            args.run_id
        )

        print("\n===== Quarantine 처리 결과 =====")

        print(result)

        print(
            "\n[SUCCESS] "
            "Quarantine V2 검증 완료"
        )

    finally:

        if validated_df is not None:
            validated_df.unpersist()

        if raw_df is not None:
            raw_df.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
