
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_manifest import (
    read_bronze_events,
    get_ingest_date
)


# ==========================================
# 1. 원천 컬럼 표준화 매핑
# ==========================================

COLUMN_MAPPING = {
    "CODENAME": "category",
    "GUNAME": "district",
    "TITLE": "title",
    "DATE": "date_text",
    "PLACE": "venue",
    "ORG_NAME": "organization",
    "USE_TRGT": "target_audience",
    "USE_FEE": "fee_text",
    "INQUIRY": "contact",
    "PLAYER": "performers",
    "PROGRAM": "program",
    "ETC_DESC": "description",
    "ORG_LINK": "official_url",
    "MAIN_IMG": "image_url",
    "RGSTDATE": "registered_date",
    "TICKET": "ticket_type",
    "STRTDATE": "start_date",
    "END_DATE": "end_date",
    "THEMECODE": "theme",
    "LOT": "longitude",
    "LAT": "latitude",
    "IS_FREE": "is_free",
    "HMPG_ADDR": "source_url",
    "PRO_TIME": "schedule_text"
}


# ==========================================
# 2. 원천 스키마 검증
# ==========================================

def validate_source_schema(df):

    expected_columns = set(COLUMN_MAPPING.keys())
    actual_columns = set(df.columns)

    missing_columns = (
        expected_columns - actual_columns
    )

    unexpected_columns = (
        actual_columns - expected_columns
    )

    if missing_columns or unexpected_columns:

        raise RuntimeError(
            "원천 스키마 변경 감지: "
            f"누락={sorted(missing_columns)}, "
            f"추가={sorted(unexpected_columns)}"
        )

    invalid_types = [
        (name, dtype)
        for name, dtype in df.dtypes
        if dtype != "string"
    ]

    if invalid_types:

        raise RuntimeError(
            f"원천 데이터 타입 변경: {invalid_types}"
        )

    print("[PASS] 원천 스키마 검증 완료")


# ==========================================
# 3. Bronze 데이터 읽기
# ==========================================

def read_events(spark, run_id):

    raw_df, manifest = read_bronze_events(
        spark,
        run_id
    )

    validate_source_schema(raw_df)

    return raw_df, manifest


# ==========================================
# 4. 원천 레코드 해시 생성
# ==========================================

def source_hash_expression(columns):

    return F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.col(c)
                    for c in sorted(columns)
                ]
            ),
            {"ignoreNullFields": "false"}
        ),
        256
    )


# ==========================================
# 5. 데이터 표준화
# ==========================================

def standardize_events(df, run_id):

    # 배치 ID 유효성 검사
    get_ingest_date(run_id)

    # 5-1. 원천 스키마 검증
    validate_source_schema(df)

    # 5-2. 원천 레코드 기반 변경 감지 해시
    df = df.withColumn(
        "source_hash",
        source_hash_expression(df.columns)
    )

    # 5-3. 컬럼명 표준화
    for source, target in COLUMN_MAPPING.items():

        df = df.withColumnRenamed(
            source,
            target
        )

    # 5-4. 공백 및 빈 문자열 처리
    for name, dtype in df.dtypes:

        if dtype == "string":

            df = df.withColumn(
                name,
                F.when(
                    F.trim(F.col(name)) == "",
                    F.lit(None).cast("string")
                ).otherwise(
                    F.trim(F.col(name))
                )
            )

    # 5-5. 원천 시스템 구분
    df = df.withColumn(
        "source_system",
        F.lit("SEOUL")
    )

    # 5-6. 원천 행사 ID 추출
    df = df.withColumn(
        "source_event_id",
        F.regexp_extract(
            F.col("source_url"),
            r"[?&]cultcode=([0-9]+)",
            1
        )
    )

    df = df.withColumn(
        "source_event_id",
        F.when(
            F.col("source_event_id") == "",
            F.lit(None).cast("string")
        ).otherwise(
            F.col("source_event_id")
        )
    )

    # 5-7. 통합 업무 키 생성
    df = df.withColumn(
        "event_key",
        F.concat(
            F.col("source_system"),
            F.lit("_"),
            F.col("source_event_id")
        )
    )

    # 5-8. 날짜 타입 변환
    for name in [
        "start_date",
        "end_date",
        "registered_date"
    ]:

        df = df.withColumn(
            name,
            F.expr(
                f"try_cast("
                f"substring({name}, 1, 10)"
                f" AS DATE)"
            )
        )

    # 5-9. 위도 및 경도 타입 변환
    for name in [
        "latitude",
        "longitude"
    ]:

        df = df.withColumn(
            name,
            F.expr(
                f"try_cast({name} AS DOUBLE)"
            )
        )

    # 5-10. 무료 여부 표준화
    df = df.withColumn(
        "is_free",
        F.when(
            F.col("is_free") == "무료",
            F.lit(True)
        ).when(
            F.col("is_free") == "유료",
            F.lit(False)
        ).otherwise(
            F.lit(None).cast("boolean")
        )
    )

    # 5-11. ETL 관리 컬럼 생성
    df = (
        df.withColumn(
            "run_id",
            F.lit(run_id)
        )
        .withColumn(
            "ingested_at",
            F.to_timestamp(
                F.lit(run_id),
                "yyyyMMdd'T'HHmmssSSSSSSX"
            )
        )
        .withColumn(
            "processed_at",
            F.current_timestamp()
        )
    )

    return df


# ==========================================
# 6. 표준화 결과 검증
# ==========================================

def validate_standardization(
    df,
    manifest,
    run_id
):

    total_count = df.count()

    expected_count = manifest["total_rows"]

    if total_count != expected_count:

        raise RuntimeError(
            "표준화 건수 불일치"
        )

    invalid_run_id_count = df.filter(
        F.col("run_id").isNull()
        | (F.col("run_id") != run_id)
    ).count()

    invalid_timestamp_count = df.filter(
        F.col("ingested_at").isNull()
        | F.col("processed_at").isNull()
    ).count()

    invalid_hash_count = df.filter(
        F.col("source_hash").isNull()
        | (F.length("source_hash") != 64)
    ).count()

    missing_key_count = df.filter(
        F.col("event_key").isNull()
    ).count()

    invalid_date_count = df.filter(
        F.col("end_date") < F.col("start_date")
    ).count()

    if (
        invalid_run_id_count > 0
        or invalid_timestamp_count > 0
        or invalid_hash_count > 0
    ):

        raise RuntimeError(
            "ETL 관리 컬럼 검증 실패"
        )

    print("\n===== 표준화 검증 =====")

    print("RUN_ID:", run_id)
    print(f"예상 건수: {expected_count:,}")
    print(f"실제 건수: {total_count:,}")
    print(f"업무 키 누락: {missing_key_count:,}")
    print(f"날짜 역전: {invalid_date_count:,}")
    print(f"배치 ID 불일치: {invalid_run_id_count:,}")
    print(f"타임스탬프 오류: {invalid_timestamp_count:,}")
    print(f"원천 해시 오류: {invalid_hash_count:,}")

    print("\n===== 무료 여부 분포 =====")

    df.groupBy(
        "is_free"
    ).count().show()

    print("\n===== ETL 관리 정보 =====")

    df.select(
        "run_id",
        "ingested_at",
        "processed_at"
    ).distinct().show(truncate=False)


# ==========================================
# 7. 메인 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow Standardization"
    )

    parser.add_argument(
        "--run-id",
        required=True,
        help="처리할 원천 수집 배치 ID"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Standardization")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    standard_df = None

    try:

        # Bronze Manifest 기반 데이터 읽기
        raw_df, manifest = read_events(
            spark,
            args.run_id
        )

        # 원천 데이터 표준화
        standard_df = standardize_events(
            raw_df,
            args.run_id
        ).cache()

        # 최초 평가 및 캐시 적재
        standard_df.count()

        print("\n===== 표준화 스키마 =====")

        standard_df.printSchema()

        print("\n===== 표준화 데이터 =====")

        standard_df.select(
            "event_key",
            "title",
            "start_date",
            "end_date",
            "is_free",
            "latitude",
            "longitude"
        ).show(10, truncate=False)

        # 표준화 결과 검증
        validate_standardization(
            standard_df,
            manifest,
            args.run_id
        )

        print(
            "\n[SUCCESS] "
            "표준화 파라미터 검증 완료"
        )

    finally:

        if standard_df is not None:
            standard_df.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
