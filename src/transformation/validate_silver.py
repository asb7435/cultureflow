
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from standardize_seoul import (
    read_events,
    standardize_events
)

from parse_event_prices import enrich_prices
from event_quality_rules import validate_events


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Data-Quality")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        raw_df = read_events(spark)

        standard_df = standardize_events(raw_df)

        parsed_df = enrich_prices(standard_df)

        validated_df = validate_events(
            parsed_df
        ).cache()

        total_count = validated_df.count()

        print("\n===== 데이터 품질 상태 =====")

        (
            validated_df
            .groupBy("dq_status")
            .count()
            .orderBy("dq_status")
            .show()
        )

        print("\n===== ERROR 규칙별 발생 건수 =====")

        (
            validated_df
            .select(
                F.explode("dq_errors").alias("rule_id")
            )
            .groupBy("rule_id")
            .count()
            .orderBy("rule_id")
            .show()
        )

        print("\n===== WARNING 규칙별 발생 건수 =====")

        (
            validated_df
            .select(
                F.explode("dq_warnings").alias("rule_id")
            )
            .groupBy("rule_id")
            .count()
            .orderBy("rule_id")
            .show()
        )

        valid_df = validated_df.filter(
            F.col("dq_status") != "ERROR"
        )

        rejected_df = validated_df.filter(
            F.col("dq_status") == "ERROR"
        )

        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        print("\n===== 입출력 정합성 검증 =====")

        print(f"전체 입력: {total_count:,}")
        print(f"적재 가능: {valid_count:,}")
        print(f"격리 대상: {rejected_count:,}")

        if total_count != valid_count + rejected_count:
            raise RuntimeError(
                "입출력 건수 불일치"
            )

        print("\n===== 격리 대상 샘플 =====")

        rejected_df.select(
            "event_key",
            "title",
            "start_date",
            "end_date",
            "dq_errors",
            "dq_warnings"
        ).show(10, truncate=False)

        validated_df.unpersist()

        print("[SUCCESS] 데이터 품질 검증 완료")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
