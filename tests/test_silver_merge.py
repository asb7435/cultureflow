
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import bronze_to_silver as etl


TEST_TABLE = "cultureflow.silver.merge_integration_test"


def create_events(spark, rows):

    df = spark.createDataFrame(
        rows,
        "event_key STRING, title STRING, price BIGINT"
    )

    return df.withColumn(
        "source_hash",
        F.sha2(
            F.to_json(
                F.struct("event_key", "title", "price")
            ),
            256
        )
    )


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Merge-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    original_target = etl.TARGET_TABLE

    try:

        # 실제 Silver 테이블 대신 테스트 테이블 사용
        etl.TARGET_TABLE = TEST_TABLE

        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {TEST_TABLE} (
                event_key STRING,
                title STRING,
                price BIGINT,
                source_hash STRING
            )
            USING iceberg
            TBLPROPERTIES (
                'format-version' = '2',
                'write.merge.mode' = 'copy-on-write'
            )
        """)

        # 테스트 재실행을 위해 초기화
        spark.sql(f"DELETE FROM {TEST_TABLE}")

        # 1. 초기 데이터 적재
        initial_df = create_events(spark, [
            ("TEST_001", "전시회 A", 10000),
            ("TEST_002", "공연 B", 20000),
            ("TEST_003", "공연 C", 30000)
        ])

        etl.merge_events(spark, initial_df)

        print("\n===== 초기 데이터 =====")

        spark.table(TEST_TABLE).orderBy(
            "event_key"
        ).show(truncate=False)

        # 2. 신규 및 변경 배치 생성
        source_df = create_events(spark, [
            ("TEST_001", "전시회 A", 10000),
            ("TEST_002", "공연 B", 25000),
            ("TEST_004", "전시회 D", 15000)
        ])

        # 3. 변경 유형 분석
        metrics = etl.analyze_changes(
            spark,
            source_df
        )

        print("\n===== 변경 유형 분석 =====")
        print(metrics)

        assert metrics == {
            "INSERT": 1,
            "UPDATE": 1,
            "SKIP": 1
        }, "변경 유형 분석 실패"

        # 4. MERGE 실행
        etl.merge_events(spark, source_df)

        spark.catalog.refreshTable(TEST_TABLE)

        result_df = spark.table(TEST_TABLE)

        print("\n===== MERGE 결과 =====")

        result_df.orderBy(
            "event_key"
        ).show(truncate=False)

        # 5. 실제 데이터 검증
        actual = {
            row["event_key"]: row["price"]
            for row in result_df.collect()
        }

        expected = {
            "TEST_001": 10000,
            "TEST_002": 25000,
            "TEST_003": 30000,
            "TEST_004": 15000
        }

        assert result_df.count() == 4
        assert actual == expected

        # 6. 동일 변경 배치 재검증
        retry_metrics = etl.analyze_changes(
            spark,
            source_df
        )

        print("\n===== 재실행 대상 분석 =====")
        print(retry_metrics)

        assert retry_metrics == {
            "INSERT": 0,
            "UPDATE": 0,
            "SKIP": 3
        }, "재실행 변경 감지 검증 실패"

        # 7. 운영 대상 테이블 보호 확인
        production_count = spark.table(
            original_target
        ).count()

        print("\n===== 실제 Silver 테이블 확인 =====")
        print(f"전체 건수: {production_count:,}")

        assert production_count == 19738

        print("\n[SUCCESS] MERGE 통합 테스트 완료")

    finally:

        etl.TARGET_TABLE = original_target
        spark.stop()


if __name__ == "__main__":
    main()
