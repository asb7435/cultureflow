import argparse
import json
import time

from datetime import datetime, timezone, date
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_manifest import get_ingest_date


HISTORY_TABLE = "cultureflow.ops.etl_run_history"

PIPELINE_NAME = "cultureflow_seoul"

METRIC_COLUMNS = [
    "input_count",
    "pass_count",
    "warning_count",
    "valid_count",
    "rejected_count",
    "insert_count",
    "update_count",
    "skip_count",
    "quarantine_count",
    "before_count",
    "after_count",
    "duplicate_count",
    "hash_mismatch_count"
]


# ==========================================
# 1. 실행 이력 관리 클래스
# ==========================================

class ETLHistory:

    def __init__(
        self,
        spark,
        run_id,
        task_name,
        target_table=None,
        pipeline_run_id=None
    ):

        self.spark = spark
        self.run_id = run_id
        self.task_name = task_name

        self.pipeline_run_id = (
            pipeline_run_id or str(uuid4())
        )

        self.execution_id = str(uuid4())

        self.target_table = target_table

        self.ingest_date = date.fromisoformat(
            get_ingest_date(run_id)
        )

        self.started_at = None
        self.start_time = None
        self.record = None

        self.schema = spark.table(
            HISTORY_TABLE
        ).schema


    # ======================================
    # 2. DataFrame 생성
    # ======================================

    def build_dataframe(self, record):

        row = tuple(
            record.get(field.name)
            for field in self.schema.fields
        )

        return self.spark.createDataFrame(
            [row],
            schema=self.schema
        )


    # ======================================
    # 3. 실행 상태 검증
    # ======================================

    def verify_status(self, expected_status):

        self.spark.catalog.refreshTable(
            HISTORY_TABLE
        )

        rows = (
            self.spark.table(HISTORY_TABLE)
            .filter(
                F.col("execution_id")
                == self.execution_id
            )
            .select("status")
            .collect()
        )

        if len(rows) != 1:

            raise RuntimeError(
                "실행 이력 개수 불일치: "
                f"{self.execution_id}"
            )

        if rows[0]["status"] != expected_status:

            raise RuntimeError(
                "실행 이력 상태 불일치"
            )


    # ======================================
    # 4. RUNNING 이력 생성
    # ======================================

    def start_execution(self):

        if self.record is not None:
            raise RuntimeError(
                "이미 시작된 실행입니다."
            )

        self.started_at = datetime.now(
            timezone.utc
        )

        self.start_time = time.monotonic()

        self.record = {
            field.name: None
            for field in self.schema.fields
        }

        self.record.update({
            "execution_id": self.execution_id,
            "pipeline_run_id": self.pipeline_run_id,
            "run_id": self.run_id,
            "pipeline_name": PIPELINE_NAME,
            "task_name": self.task_name,
            "source_system": "SEOUL",
            "target_table": self.target_table,
            "ingest_date": self.ingest_date,
            "status": "RUNNING",
            "started_at": self.started_at,
            "created_at": self.started_at,
            "updated_at": self.started_at
        })

        df = self.build_dataframe(
            self.record
        )

        df.writeTo(HISTORY_TABLE).append()

        self.verify_status("RUNNING")

        print("\n===== ETL 실행 이력 생성 =====")
        print("EXECUTION_ID:", self.execution_id)
        print("PIPELINE_RUN_ID:", self.pipeline_run_id)
        print("RUN_ID:", self.run_id)
        print("TASK_NAME:", self.task_name)
        print("STATUS: RUNNING")

        return self.execution_id


    # ======================================
    # 5. 실행 이력 상태 갱신
    # ======================================

    def finish_execution(
        self,
        status,
        metrics=None,
        error=None
    ):

        if status not in {"SUCCESS", "FAILED"}:

            raise ValueError(
                f"잘못된 종료 상태: {status}"
            )

        if self.record is None:

            raise RuntimeError(
                "실행 시작 이력이 없습니다."
            )

        self.verify_status("RUNNING")

        completed_at = datetime.now(
            timezone.utc
        )

        duration = round(
            time.monotonic() - self.start_time,
            3
        )

        metrics = metrics or {}

        record = self.record.copy()

        record.update({
            "status": status,
            "completed_at": completed_at,
            "duration_seconds": duration,
            "updated_at": completed_at,
            "metrics_json": json.dumps(
                metrics,
                ensure_ascii=False,
                default=str
            )
        })

        # 정형화된 실행 지표 저장
        for name in METRIC_COLUMNS:

            value = metrics.get(name)

            record[name] = (
                int(value)
                if value is not None
                else None
            )

        if error is not None:

            record["error_type"] = (
                type(error).__name__
            )

            record["error_message"] = (
                str(error)[:4000]
            )

        df = self.build_dataframe(record)

        view_name = (
            "etl_history_"
            + self.execution_id.replace("-", "")
        )

        df.createOrReplaceTempView(
            view_name
        )

        try:

            self.spark.sql(f"""
                MERGE INTO {HISTORY_TABLE} AS t

                USING {view_name} AS s

                ON t.execution_id = s.execution_id

                WHEN MATCHED
                    AND t.status = 'RUNNING'

                THEN UPDATE SET *
            """)

        finally:

            self.spark.catalog.dropTempView(
                view_name
            )

        self.verify_status(status)

        self.record = record

        print("\n===== ETL 실행 이력 갱신 =====")
        print("EXECUTION_ID:", self.execution_id)
        print("TASK_NAME:", self.task_name)
        print("STATUS:", status)
        print("DURATION_SECONDS:", duration)

        return record


    # ======================================
    # 6. 성공 처리
    # ======================================

    def success(self, metrics=None):

        return self.finish_execution(
            status="SUCCESS",
            metrics=metrics
        )


    # ======================================
    # 7. 실패 처리
    # ======================================

    def fail(self, error, metrics=None):

        return self.finish_execution(
            status="FAILED",
            metrics=metrics,
            error=error
        )


# ==========================================
# 8. 마지막 성공 배치 조회
# ==========================================

def get_latest_successful_run(
    spark,
    task_name,
    target_table
):

    spark.catalog.refreshTable(
        HISTORY_TABLE
    )

    result = (
        spark.table(HISTORY_TABLE)
        .filter(
            (F.col("pipeline_name") == PIPELINE_NAME)
            & (F.col("source_system") == "SEOUL")
            & (F.col("task_name") == task_name)
            & (F.col("target_table") == target_table)
            & (F.col("status") == "SUCCESS")
        )
        .agg(
            F.max("run_id").alias("latest_run_id")
        )
        .first()
    )

    return result["latest_run_id"]


# ==========================================
# 9. 실행 이력 모듈 통합 테스트
# ==========================================

def run_self_test(spark, run_id):

    pipeline_run_id = (
        "test-" + str(uuid4())
    )

    print("\n===== TEST 01. 성공 이력 =====")

    success_history = ETLHistory(
        spark=spark,
        run_id=run_id,
        task_name="history_self_test",
        target_table="TEST_ONLY",
        pipeline_run_id=pipeline_run_id
    )

    success_history.start_execution()

    # 테스트 전용 가상 실행 지표
    success_history.success({
        "input_count": 100,
        "pass_count": 90,
        "warning_count": 5,
        "valid_count": 95,
        "rejected_count": 5,
        "insert_count": 80,
        "update_count": 10,
        "skip_count": 5,
        "quarantine_count": 5,
        "test_only": True
    })

    print("\n===== TEST 02. 실패 이력 =====")

    failed_history = ETLHistory(
        spark=spark,
        run_id=run_id,
        task_name="history_self_test",
        target_table="TEST_ONLY",
        pipeline_run_id=pipeline_run_id
    )

    failed_history.start_execution()

    try:

        raise RuntimeError(
            "의도적으로 발생시킨 테스트 예외"
        )

    except RuntimeError as error:

        failed_history.fail(
            error,
            metrics={"test_only": True}
        )

    print("\n===== TEST 03. 실행 이력 조회 =====")

    result_df = (
        spark.table(HISTORY_TABLE)
        .filter(
            F.col("pipeline_run_id")
            == pipeline_run_id
        )
    )

    rows = result_df.collect()

    if len(rows) != 2:

        raise RuntimeError(
            "테스트 이력 개수 불일치"
        )

    statuses = {
        row["status"]
        for row in rows
    }

    if statuses != {"SUCCESS", "FAILED"}:

        raise RuntimeError(
            "테스트 실행 상태 불일치"
        )

    if len({
        row["execution_id"]
        for row in rows
    }) != 2:

        raise RuntimeError(
            "execution_id 중복"
        )

    success_row = next(
        row for row in rows
        if row["status"] == "SUCCESS"
    )

    failed_row = next(
        row for row in rows
        if row["status"] == "FAILED"
    )

    if (
        success_row["input_count"] != 100
        or success_row["valid_count"] != 95
        or success_row["rejected_count"] != 5
    ):

        raise RuntimeError(
            "성공 지표 저장 오류"
        )

    if (
        failed_row["error_type"] != "RuntimeError"
        or not failed_row["error_message"]
        or failed_row["input_count"] is not None
    ):

        raise RuntimeError(
            "실패 정보 저장 오류"
        )

    if any(
        row["completed_at"] is None
        or row["duration_seconds"] is None
        or row["duration_seconds"] < 0
        for row in rows
    ):

        raise RuntimeError(
            "실행 시각 또는 소요 시간 오류"
        )

    result_df.select(
        "task_name",
        "status",
        "input_count",
        "valid_count",
        "rejected_count",
        "error_type",
        "duration_seconds"
    ).show(truncate=False)

    print("\n===== TEST 04. 마지막 성공 배치 =====")

    latest_run = get_latest_successful_run(
        spark,
        task_name="history_self_test",
        target_table="TEST_ONLY"
    )

    print("LATEST_SUCCESSFUL_RUN:", latest_run)

    if latest_run != run_id:

        raise RuntimeError(
            "마지막 성공 배치 조회 오류"
        )

    print("\n[PASS] SUCCESS 이력 검증")
    print("[PASS] FAILED 이력 검증")
    print("[PASS] execution_id 유일성 검증")
    print("[PASS] 처리 지표 저장 검증")
    print("[PASS] 오류 정보 저장 검증")
    print("[PASS] 마지막 성공 배치 조회")

    print(
        "\n[SUCCESS] ETL History 모듈 검증 완료"
    )


# ==========================================
# 10. 메인 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow ETL History Manager"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    parser.add_argument(
        "--self-test",
        action="store_true"
    )

    args = parser.parse_args()

    if not args.self_test:

        parser.error(
            "독립 실행 시 --self-test가 필요합니다."
        )

    spark = (
        SparkSession.builder
        .appName("CultureFlow-ETL-History")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        run_self_test(
            spark,
            args.run_id
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
