import sys

from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

import kafka_to_bronze as etl


PRODUCTION_TABLE = etl.TABLE_NAME

TEST_ID = uuid4().hex[:12]

TEST_TABLE = (
    "cultureflow.bronze."
    "cdc_recovery_test_" + TEST_ID
)

CHECKPOINT = (
    "s3a://checkpoints/cdc/tests/"
    "commit_recovery/" + TEST_ID + "/"
)

DDL_PATH = Path(
    "/opt/cultureflow/sql/ddl/bronze/"
    "001_create_cdc_events.sql"
)

FAILURE_MARKER = (
    "TEST_FAILURE_AFTER_ICEBERG_COMMIT"
)


# ==========================================
# 1. 테스트 테이블 생성
# ==========================================

def create_test_table(spark):

    ddl = DDL_PATH.read_text(
        encoding="utf-8"
    )

    assert ddl.count(PRODUCTION_TABLE) == 1

    test_ddl = ddl.replace(
        PRODUCTION_TABLE,
        TEST_TABLE,
        1
    )

    assert PRODUCTION_TABLE not in test_ddl

    assert not spark.catalog.tableExists(
        TEST_TABLE
    )

    spark.sql(test_ddl)

    production_schema = (
        spark.table(PRODUCTION_TABLE).schema
    )

    test_schema = (
        spark.table(TEST_TABLE).schema
    )

    assert production_schema == test_schema

    assert spark.table(TEST_TABLE).count() == 0

    print("[PASS] Isolated test table created")
    print("[PASS] DDL schema consistency")


# ==========================================
# 2. Checkpoint 상태 검증
# ==========================================

def list_checkpoint_files(spark):

    path = spark._jvm.org.apache.hadoop.fs.Path(
        CHECKPOINT
    )

    fs = path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    files = []

    if fs.exists(path):

        iterator = fs.listFiles(path, True)

        while iterator.hasNext():

            files.append(
                iterator.next()
                .getPath()
                .toString()
            )

    return files


def validate_checkpoint(spark, committed):

    files = list_checkpoint_files(spark)

    offset_exists = any(
        file.endswith("/offsets/0")
        for file in files
    )

    commit_exists = any(
        file.endswith("/commits/0")
        for file in files
    )

    assert offset_exists

    assert commit_exists == committed

    print("CHECKPOINT_OFFSET_0:", offset_exists)
    print("CHECKPOINT_COMMIT_0:", commit_exists)

    print("[PASS] Checkpoint state validation")


# ==========================================
# 3. Streaming 실행
# ==========================================

def run_stream(spark, callback):

    source = etl.transform_events(
        etl.read_kafka(spark)
    )

    query = (
        source.writeStream
        .foreachBatch(callback)
        .option(
            "checkpointLocation",
            CHECKPOINT
        )
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )

    try:

        if not query.awaitTermination(300):

            raise TimeoutError(
                "Recovery streaming timeout"
            )

    finally:

        if query.isActive:

            query.stop()


# ==========================================
# 4. 테스트 데이터 정합성
# ==========================================

def validate_test_table(spark, baseline):

    spark.catalog.refreshTable(TEST_TABLE)

    target = spark.table(TEST_TABLE)

    etl.validate_unique_keys(
        target,
        "RECOVERY_TARGET"
    )

    assert target.count() == 18

    columns = (
        etl.KEY_COLUMNS
        + etl.PAYLOAD_COLUMNS
    )

    expected = baseline.select(*columns)

    actual = target.select(*columns)

    assert expected.exceptAll(actual).count() == 0

    assert actual.exceptAll(expected).count() == 0

    assert target.filter(
        F.col("is_tombstone")
    ).count() == 3

    print("[PASS] Recovery data reconciliation")


# ==========================================
# 5. 테스트 자원 정리
# ==========================================

def cleanup(spark):

    assert TEST_TABLE.startswith(
        "cultureflow.bronze.cdc_recovery_test_"
    )

    assert TEST_TABLE != PRODUCTION_TABLE

    assert CHECKPOINT.startswith(
        "s3a://checkpoints/cdc/tests/commit_recovery/"
    )

    spark.sql(
        f"DROP TABLE {TEST_TABLE} PURGE"
    )

    path = spark._jvm.org.apache.hadoop.fs.Path(
        CHECKPOINT
    )

    fs = path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    if fs.exists(path):

        if not fs.delete(path, True):

            raise RuntimeError(
                "Test checkpoint cleanup failed"
            )

    print("[PASS] Isolated test resources cleaned")


# ==========================================
# 6. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowCDCCommitRecoveryV2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    baseline = None

    table_created = False

    success = False

    observed = {
        "failed_batch": None,
        "replayed_batch": None,
        "replayed_rows": 0
    }

    try:

        print("SPARK_VERSION:", spark.version)

        print("TEST_TABLE:", TEST_TABLE)

        print("TEST_CHECKPOINT:", CHECKPOINT)

        baseline = (
            spark.table(PRODUCTION_TABLE)
            .select(*etl.TARGET_COLUMNS)
            .persist()
        )

        assert baseline.count() == 18

        create_test_table(spark)

        table_created = True

        etl.TABLE_NAME = TEST_TABLE

        # ==================================
        # PHASE 1. Commit 이후 장애 주입
        # ==================================

        def fail_after_commit(batch_df, batch_id):

            observed["failed_batch"] = batch_id

            etl.process_micro_batch(
                batch_df,
                batch_id
            )

            session = batch_df.sparkSession

            session.catalog.refreshTable(
                TEST_TABLE
            )

            assert session.table(
                TEST_TABLE
            ).count() == 18

            print(
                "[PASS] Iceberg commit completed"
            )

            print(
                "[INJECT] Failure before checkpoint commit"
            )

            raise RuntimeError(FAILURE_MARKER)

        print(
            "\n===== PHASE 1: FAILURE INJECTION ====="
        )

        try:

            run_stream(
                spark,
                fail_after_commit
            )

        except Exception as error:

            if FAILURE_MARKER not in str(error):

                raise

            print(
                "[PASS] Expected failure detected"
            )

        else:

            raise AssertionError(
                "Expected streaming failure missing"
            )

        assert observed["failed_batch"] == 0

        validate_test_table(
            spark,
            baseline
        )

        validate_checkpoint(
            spark,
            committed=False
        )

        # ==================================
        # PHASE 2. 동일 Checkpoint 복구
        # ==================================

        def recover_batch(batch_df, batch_id):

            observed["replayed_batch"] = batch_id

            observed["replayed_rows"] += (
                batch_df.count()
            )

            etl.process_micro_batch(
                batch_df,
                batch_id
            )

        print(
            "\n===== PHASE 2: CHECKPOINT RECOVERY ====="
        )

        run_stream(
            spark,
            recover_batch
        )

        assert (
            observed["failed_batch"]
            == observed["replayed_batch"]
            == 0
        )

        assert observed["replayed_rows"] == 18

        validate_test_table(
            spark,
            baseline
        )

        validate_checkpoint(
            spark,
            committed=True
        )

        # ==================================
        # PHASE 3. 운영 테이블 보호 검증
        # ==================================

        spark.catalog.refreshTable(
            PRODUCTION_TABLE
        )

        production = spark.table(
            PRODUCTION_TABLE
        ).select(*etl.TARGET_COLUMNS)

        assert production.count() == 18

        assert baseline.exceptAll(
            production
        ).count() == 0

        assert production.exceptAll(
            baseline
        ).count() == 0

        print("[PASS] Production table unchanged")

        print("\n===== COMMIT RECOVERY SUMMARY =====")

        print(
            "FAILED_BATCH:",
            observed["failed_batch"]
        )

        print(
            "REPLAYED_BATCH:",
            observed["replayed_batch"]
        )

        print(
            "REPLAYED_ROWS:",
            observed["replayed_rows"]
        )

        print("RECOVERY_ROWS: 18")
        print("DUPLICATE_OFFSETS: 0")
        print("PRODUCTION_ROWS: 18")
        print("CHECKPOINT_COMMITTED: True")

        success = True

    finally:

        etl.TABLE_NAME = PRODUCTION_TABLE

        try:

            if success and table_created:

                cleanup(spark)

        finally:

            if baseline is not None:

                baseline.unpersist()

            spark.stop()

    print("[SUCCESS] CDC commit recovery test V2")


if __name__ == "__main__":
    main()
