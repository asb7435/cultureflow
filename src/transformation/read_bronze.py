
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


RAW_PATH = (
    "s3a://bronze/seoul/cultural_events/"
    "ingest_date=2026-11-28/"
    "run_id=20261127T185548509235Z/"
    "page_*.json"
)

EXPECTED_COUNT = 19794


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Bronze-Reader")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        # 1. MinIO 원천 JSON 읽기
        raw_df = (
            spark.read
            .option("multiLine", "true")
            .json(RAW_PATH)
        )

        print("\n===== 원천 JSON 스키마 =====")
        raw_df.printSchema()

        # 2. 중첩 배열을 개별 행으로 변환
        events_df = (
            raw_df
            .select(
                F.explode(
                    "culturalEventInfo.row"
                ).alias("event")
            )
            .select("event.*")
        )

        print("\n===== 행사 데이터 스키마 =====")
        events_df.printSchema()

        # 3. 수집 건수 검증
        actual_count = events_df.count()

        print("\n===== 데이터 검증 =====")
        print(f"예상 건수: {EXPECTED_COUNT:,}")
        print(f"실제 건수: {actual_count:,}")
        print(f"전체 컬럼 수: {len(events_df.columns)}")

        if actual_count != EXPECTED_COUNT:
            raise RuntimeError("데이터 건수 불일치")

        # 4. 샘플 데이터 조회
        events_df.select(
            "TITLE",
            "CODENAME",
            "GUNAME",
            "STRTDATE",
            "END_DATE"
        ).show(5, truncate=False)

        print("[SUCCESS] Bronze 데이터 읽기 완료")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
