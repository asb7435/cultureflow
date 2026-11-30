import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

from kafka_to_bronze import (
    TABLE_NAME,
    KEY_COLUMNS,
    PAYLOAD_COLUMNS,
    TARGET_COLUMNS,
    validate_input,
    validate_unique_keys,
    analyze_changes,
    process_micro_batch
)


# ==========================================
# 1. 초기 상태 확인
# ==========================================

def load_baseline(spark):

    spark.catalog.refreshTable(TABLE_NAME)

    baseline = (
        spark.table(TABLE_NAME)
        .select(*TARGET_COLUMNS)
        .persist()
    )

    count = baseline.count()

    assert count == 18, count

    validate_unique_keys(
        baseline,
        "BASELINE"
    )

    tombstones = baseline.filter(
        F.col("is_tombstone")
    ).count()

    assert tombstones == 3

    print("BASELINE_ROWS:", count)
    print("BASELINE_TOMBSTONES:", tombstones)

    print("[PASS] Baseline validation")

    return baseline


# ==========================================
# 2. 전체 데이터 변경 여부 검증
# ==========================================

def assert_unchanged(spark, baseline):

    spark.catalog.refreshTable(TABLE_NAME)

    current = spark.table(
        TABLE_NAME
    ).select(*TARGET_COLUMNS)

    assert current.count() == baseline.count()

    missing = (
        baseline.exceptAll(current)
        .count()
    )

    extra = (
        current.exceptAll(baseline)
        .count()
    )

    assert missing == 0, missing
    assert extra == 0, extra

    validate_unique_keys(
        current,
        "FINAL_TARGET"
    )

    print("[PASS] Target unchanged")


# ==========================================
# 3. TC01 동일 메시지 강제 재처리
# ==========================================

def test_identical_replay(spark, baseline):

    print("\n===== TC01: IDENTICAL REPLAY =====")

    source = baseline.select(
        *(KEY_COLUMNS + PAYLOAD_COLUMNS)
    )

    validate_input(source)

    target = spark.table(TABLE_NAME)

    insert_count, skip_count = (
        analyze_changes(
            source,
            target
        )
    )

    assert insert_count == 0
    assert skip_count == 18

    # 기존 ETL 함수 직접 실행
    # 실제 Streaming Checkpoint는 변경하지 않음
    process_micro_batch(
        source,
        999001
    )

    assert_unchanged(spark, baseline)

    print("[PASS] TC01 identical replay")


# ==========================================
# 4. TC02 Payload 충돌 감지
# ==========================================

def test_payload_conflict(spark, baseline):

    print("\n===== TC02: PAYLOAD CONFLICT =====")

    source = (
        baseline
        .filter(~F.col("is_tombstone"))
        .orderBy(*KEY_COLUMNS)
        .limit(1)
        .select(
            *(KEY_COLUMNS + PAYLOAD_COLUMNS)
        )
        .withColumn(
            "raw_value",
            F.encode(
                F.lit("CONFLICT_TEST"),
                "UTF-8"
            )
        )
    )

    validate_input(source)

    try:

        process_micro_batch(
            source,
            999002
        )

    except RuntimeError as error:

        assert "OFFSET_PAYLOAD_CONFLICT" in str(
            error
        ), str(error)

        print("EXPECTED_ERROR:", str(error))

    else:

        raise AssertionError(
            "Payload conflict was not detected"
        )

    assert_unchanged(spark, baseline)

    print("[PASS] TC02 payload conflict")


# ==========================================
# 5. TC03 입력 Offset 중복 감지
# ==========================================

def test_duplicate_input(spark, baseline):

    print("\n===== TC03: DUPLICATE INPUT =====")

    source = (
        baseline
        .orderBy(*KEY_COLUMNS)
        .limit(1)
        .select(
            *(KEY_COLUMNS + PAYLOAD_COLUMNS)
        )
    )

    duplicated = source.unionByName(source)

    assert duplicated.count() == 2

    try:

        process_micro_batch(
            duplicated,
            999003
        )

    except RuntimeError as error:

        assert "SOURCE_DUPLICATE_OFFSETS" in str(
            error
        ), str(error)

        print("EXPECTED_ERROR:", str(error))

    else:

        raise AssertionError(
            "Duplicate source offset not detected"
        )

    assert_unchanged(spark, baseline)

    print("[PASS] TC03 duplicate input")


# ==========================================
# 6. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowBronzeCDCIdempotency")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    baseline = None

    try:

        print("SPARK_VERSION:", spark.version)

        baseline = load_baseline(spark)

        test_identical_replay(
            spark,
            baseline
        )

        test_payload_conflict(
            spark,
            baseline
        )

        test_duplicate_input(
            spark,
            baseline
        )

        assert_unchanged(
            spark,
            baseline
        )

        print("\n===== IDEMPOTENCY SUMMARY =====")
        print("TEST_CASES: 3")
        print("PASSED: 3")
        print("FAILED: 0")
        print("REPLAY_INSERT_COUNT: 0")
        print("REPLAY_SKIP_COUNT: 18")
        print("FINAL_ROWS:", baseline.count())
        print("DUPLICATE_OFFSETS: 0")

        print(
            "[SUCCESS] Bronze CDC idempotency test"
        )

    finally:

        if baseline is not None:

            baseline.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
