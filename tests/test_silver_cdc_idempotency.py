import sys

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

import bronze_to_silver_cdc as history_etl
import silver_cdc_current_state as state_etl


# ==========================================
# 1. 테스트 기준 데이터
# ==========================================

EXPECTED_COUNTS = {
    history_etl.SILVER_TABLE: 18,
    "cultureflow.silver.app_users": 4,
    "cultureflow.silver.app_favorites": 2,
    "cultureflow.silver.app_user_events": 3
}


def capture_baselines(spark):

    baselines = {}

    for table, expected_count in (
        EXPECTED_COUNTS.items()
    ):

        spark.catalog.refreshTable(table)

        df = spark.table(table).persist()

        count = df.count()

        assert count == expected_count, {
            "table": table,
            "expected": expected_count,
            "actual": count
        }

        baselines[table] = df

        print(
            "BASELINE:",
            table,
            count
        )

    return baselines


def assert_unchanged(spark, baselines):

    for table, baseline in (
        baselines.items()
    ):

        spark.catalog.refreshTable(table)

        current = spark.table(table)

        assert (
            current.count()
            == baseline.count()
        ), table

        assert (
            baseline.exceptAll(current).count()
            == 0
        ), table

        assert (
            current.exceptAll(baseline).count()
            == 0
        ), table

    print("[PASS] All Silver tables unchanged")


# ==========================================
# 2. TC01 History 전체 재처리
# ==========================================

def test_history_replay(spark):

    print("\n===== TC01: HISTORY REPLAY =====")

    target = spark.table(
        history_etl.SILVER_TABLE
    )

    bronze = history_etl.load_bronze(spark)

    parsed = history_etl.transform_cdc(
        bronze
    ).persist()

    try:

        history_etl.validate_parsed(
            parsed,
            target.schema
        )

        source = history_etl.align_schema(
            parsed,
            target
        )

        inserts, skips = (
            history_etl.analyze_changes(
                source,
                target
            )
        )

        assert inserts == 0

        assert skips == 18

        print("INSERT_COUNT:", inserts)
        print("SKIP_COUNT:", skips)

        history_etl.reconcile(
            spark,
            source,
            target.count(),
            inserts
        )

        print("[PASS] TC01 History replay")

    finally:

        parsed.unpersist()


# ==========================================
# 3. TC02 Current State 전체 재처리
# ==========================================

def test_current_state_replay(
    spark,
    history
):

    print(
        "\n===== TC02: CURRENT STATE REPLAY ====="
    )

    replay_total = 0

    for name, config in (
        state_etl.TABLE_CONFIG.items()
    ):

        target = spark.table(
            config["target"]
        )

        latest = state_etl.select_latest(
            history,
            name
        )

        source = (
            state_etl.build_current_state(
                latest,
                config
            )
            .select(*target.columns)
            .persist()
        )

        try:

            state_etl.validate_state(
                source,
                target,
                config
            )

            metrics = (
                state_etl.classify_changes(
                    source,
                    target,
                    config["pk"]
                )
            )

            assert metrics["insert"] == 0

            assert metrics["update"] == 0

            assert metrics["stale"] == 0

            assert (
                metrics["replay"]
                == target.count()
            )

            replay_total += metrics["replay"]

            print(
                "TABLE:", name,
                "| INSERT:", metrics["insert"],
                "| UPDATE:", metrics["update"],
                "| REPLAY:", metrics["replay"]
            )

        finally:

            source.unpersist()

    assert replay_total == 9

    print("TOTAL_REPLAY_SKIP:", replay_total)

    print("[PASS] TC02 Current state replay")


# ==========================================
# 4. TC03 과거 이벤트 재처리
# ==========================================

def test_stale_events(
    spark,
    history
):

    print("\n===== TC03: STALE EVENTS =====")

    config = state_etl.TABLE_CONFIG["users"]

    target = spark.table(config["target"])

    # 이미 삭제된 USER_ID 1, 2의
    # 과거 INSERT 및 UPDATE 이벤트
    old_events = history.filter(

        (F.col("source_table") == "users")

        & F.col("entity_id").isin(
            Decimal(1),
            Decimal(2)
        )

        & F.col("operation").isin(
            "INSERT",
            "UPDATE"
        )
    )

    assert old_events.count() == 4

    stale_count = 0

    # 동일 PK가 한 MERGE Source에 중복되지
    # 않도록 Operation 단위로 테스트
    for operation in ["INSERT", "UPDATE"]:

        subset = old_events.filter(
            F.col("operation") == operation
        )

        source = (
            state_etl.build_current_state(
                subset,
                config
            )
            .select(*target.columns)
            .persist()
        )

        try:

            assert source.count() == 2

            state_etl.validate_state(
                source,
                target,
                config
            )

            metrics = (
                state_etl.classify_changes(
                    source,
                    target,
                    config["pk"]
                )
            )

            assert metrics["insert"] == 0

            assert metrics["update"] == 0

            assert metrics["stale"] == 2

            assert metrics["replay"] == 0

            stale_count += metrics["stale"]

            print(
                "OPERATION:", operation,
                "| STALE_SKIP:",
                metrics["stale"]
            )

        finally:

            source.unpersist()

    deleted_users = target.filter(

        F.col("user_id").isin(
            Decimal(1),
            Decimal(2)
        )

        & F.col("is_deleted")
    )

    assert deleted_users.count() == 2

    print("STALE_SKIP_COUNT:", stale_count)

    print("RESURRECTED_USERS: 0")

    print("[PASS] TC03 Stale events")


# ==========================================
# 5. 예외 검증 공통 함수
# ==========================================

def expect_error(
    source,
    target,
    pk,
    marker
):

    try:

        state_etl.classify_changes(
            source,
            target,
            pk
        )

    except RuntimeError as error:

        assert marker in str(error), (
            str(error)
        )

        print(
            "EXPECTED_ERROR:",
            str(error)
        )

    else:

        raise AssertionError(
            "Expected error not detected: "
            + marker
        )


# ==========================================
# 6. TC04 동일 Offset 데이터 충돌
# ==========================================

def test_payload_conflict(spark):

    print(
        "\n===== TC04: PAYLOAD CONFLICT ====="
    )

    config = state_etl.TABLE_CONFIG["users"]

    target = spark.table(
        config["target"]
    )

    source = (

        target.filter(
            F.col("user_id") == Decimal(4)
        )

        .withColumn(
            "preferred_district",
            F.lit("CONFLICT_TEST")
        )
    )

    assert source.count() == 1

    expect_error(
        source,
        target,
        config["pk"],
        "CURRENT_STATE_CONFLICT"
    )

    print("[PASS] TC04 Payload conflict")


# ==========================================
# 7. TC05 Partition 변경 충돌
# ==========================================

def test_partition_conflict(spark):

    print(
        "\n===== TC05: PARTITION CONFLICT ====="
    )

    config = state_etl.TABLE_CONFIG["users"]

    target = spark.table(
        config["target"]
    )

    source = (

        target.filter(
            F.col("user_id") == Decimal(4)
        )

        .withColumn(
            "last_kafka_partition",
            F.col("last_kafka_partition") + 1
        )
    )

    assert source.count() == 1

    expect_error(
        source,
        target,
        config["pk"],
        "TARGET_PARTITION_CONFLICT"
    )

    print("[PASS] TC05 Partition conflict")


# ==========================================
# 8. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowSilverIdempotency")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    baselines = {}

    try:

        print("SPARK_VERSION:", spark.version)

        baselines = capture_baselines(spark)

        history = baselines[
            history_etl.SILVER_TABLE
        ]

        test_history_replay(spark)

        test_current_state_replay(
            spark,
            history
        )

        test_stale_events(
            spark,
            history
        )

        test_payload_conflict(spark)

        test_partition_conflict(spark)

        print(
            "\n===== TC06: DATA INTEGRITY ====="
        )

        assert_unchanged(
            spark,
            baselines
        )

        print("[PASS] TC06 Data integrity")

        print(
            "\n===== SILVER IDEMPOTENCY SUMMARY ====="
        )

        print("TEST_CASES: 6")

        print("PASSED: 6")

        print("FAILED: 0")

        print("HISTORY_REPLAY_SKIP: 18")

        print("CURRENT_STATE_REPLAY_SKIP: 9")

        print("STALE_EVENT_SKIP: 4")

        print("RESURRECTED_ENTITIES: 0")

        print("CHANGED_TARGET_ROWS: 0")

        print(
            "[SUCCESS] Silver CDC idempotency test"
        )

    finally:

        for baseline in baselines.values():

            baseline.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()
