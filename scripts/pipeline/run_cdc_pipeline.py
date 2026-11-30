import argparse
import fcntl
import json
import os
import subprocess
import time

from pathlib import Path
from datetime import datetime, timezone


PROJECT_ROOT = Path(
    __file__
).resolve().parents[2]

LOG_ROOT = (
    PROJECT_ROOT
    / "docs"
    / "profiling"
    / "cdc_runs"
)

SPARK_CONTAINER = "cultureflow-spark"

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

SPARK_CONFIG = (
    "/opt/cultureflow/config/spark-defaults.conf"
)

SRC = "/opt/cultureflow/src/streaming"

PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2",
    "org.apache.iceberg:iceberg-aws-bundle:1.9.2",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
])

MODULES = ",".join([
    f"{SRC}/cdc_types.py",
    f"{SRC}/cdc_parser.py",
    f"{SRC}/build_event_engagement.py"
])

STAGES = [
    {
        "name": "kafka_to_bronze",
        "file": "kafka_to_bronze.py",
        "args": ["--mode", "available-now"],
        "success_marker": "[SUCCESS] Kafka to Bronze ETL V2"
    },
    {
        "name": "bronze_to_silver_cdc",
        "file": "bronze_to_silver_cdc.py",
        "args": [],
        "success_marker": "[SUCCESS] Bronze to Silver CDC"
    },
    {
        "name": "silver_cdc_current_state",
        "file": "silver_cdc_current_state.py",
        "args": [],
        "success_marker": "[SUCCESS] Silver CDC current state"
    },
    {
        "name": "build_event_engagement",
        "file": "build_event_engagement.py",
        "args": [],
        "success_marker": "[SUCCESS] Gold event engagement"
    },
    {
        "name": "build_user_preferences",
        "file": "build_user_preferences.py",
        "args": [],
        "success_marker": "[SUCCESS] Gold user preferences"
    },
    {
        "name": "build_daily_user_activity",
        "file": "build_daily_user_activity.py",
        "args": [],
        "success_marker": "[SUCCESS] Gold daily user activity"
    }
]


# ==========================================
# 1. 실행 시각 및 Run ID
# ==========================================

def utc_now():

    return datetime.now(
        timezone.utc
    )


def create_run_id():

    return utc_now().strftime(
        "%Y%m%dT%H%M%S%fZ"
    )


# ==========================================
# 2. 실행 Manifest 원자적 저장
# ==========================================

def save_manifest(path, manifest):

    temporary = path.with_suffix(".tmp")

    with temporary.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            manifest,
            file,
            ensure_ascii=False,
            indent=2
        )

        file.flush()

        os.fsync(file.fileno())

    temporary.replace(path)


# ==========================================
# 3. Spark 실행 명령 생성
# ==========================================

def build_command(stage):

    return [
        "docker",
        "exec",
        "-e",
        "PYTHONDONTWRITEBYTECODE=1",
        SPARK_CONTAINER,
        SPARK_SUBMIT,
        "--properties-file",
        SPARK_CONFIG,
        "--packages",
        PACKAGES,
        "--driver-memory",
        "1536m",
        "--py-files",
        MODULES,
        f"{SRC}/{stage['file']}",
        *stage["args"]
    ]


# ==========================================
# 4. 단계별 핵심 로그 출력
# ==========================================

def print_stage_summary(log_path):

    prefixes = (
        "[SUCCESS]",
        "[BATCH]",
        "[SKIP]",
        "INSERT_COUNT:",
        "UPDATE_COUNT:",
        "SKIP_COUNT:",
        "REPLAY_SKIP_COUNT:",
        "STALE_SKIP_COUNT:",
        "BEFORE_COUNT:",
        "AFTER_COUNT:",
        "TOTAL_ROWS:",
        "TOTAL_EVENTS:",
        "TOTAL_PREFERENCE_ROWS:",
        "TOTAL_STATE_ROWS:",
        "TOTAL_ACTIVITIES:",
        "DUPLICATE_OFFSETS:",
        "DUPLICATE_KEYS:",
        "MISSING_RECORDS:"
    )

    with log_path.open(
        encoding="utf-8",
        errors="replace"
    ) as file:

        for line in file:

            line = line.rstrip()

            if line.startswith(prefixes):

                print(line)


def has_success_marker(path, marker):

    with path.open(
        encoding="utf-8",
        errors="replace"
    ) as file:

        return any(
            line.strip() == marker
            for line in file
        )


# ==========================================
# 5. 단일 ETL 단계 실행
# ==========================================

def run_stage(
    stage,
    run_dir,
    manifest,
    manifest_path
):

    name = stage["name"]

    log_path = (
        run_dir / f"{name}.log"
    )

    record = {
        "stage": name,
        "status": "RUNNING",
        "started_at": utc_now().isoformat(),
        "completed_at": None,
        "duration_seconds": None,
        "return_code": None,
        "error_type": None,
        "log_file": log_path.name
    }

    manifest["stages"].append(record)

    save_manifest(
        manifest_path,
        manifest
    )

    started = time.monotonic()

    print(
        f"\n===== STAGE: {name} =====",
        flush=True
    )

    try:

        with log_path.open(
            "w",
            encoding="utf-8"
        ) as output:

            result = subprocess.run(
                build_command(stage),
                cwd=PROJECT_ROOT,
                stdout=output,
                stderr=subprocess.STDOUT,
                check=False
            )

        record["return_code"] = (
            result.returncode
        )

        if result.returncode != 0:

            raise RuntimeError(
                f"STAGE_EXIT_CODE: {result.returncode}"
            )

        if not has_success_marker(
            log_path,
            stage["success_marker"]
        ):

            raise RuntimeError(
                "SUCCESS_MARKER_MISSING"
            )

        record["status"] = "SUCCESS"

        print_stage_summary(log_path)

    except BaseException as error:

        record["status"] = "FAILED"

        record["error_type"] = (
            type(error).__name__
        )

        print("FAILED_STAGE:", name)
        print("FAILURE_LOG:", log_path)

        raise

    finally:

        record["completed_at"] = (
            utc_now().isoformat()
        )

        record["duration_seconds"] = round(
            time.monotonic() - started,
            3
        )

        save_manifest(
            manifest_path,
            manifest
        )

    print(
        "DURATION_SECONDS:",
        record["duration_seconds"]
    )

    print("[PASS] Stage completed")


# ==========================================
# 6. 최종 Gold 검증
# ==========================================

def run_validation(
    run_dir,
    manifest,
    manifest_path
):

    log_path = (
        run_dir / "final_validation.log"
    )

    query = """
        SELECT
            'bronze_cdc',
            COUNT(*)
        FROM cultureflow.bronze.cdc_events

        UNION ALL

        SELECT
            'silver_history',
            COUNT(*)
        FROM cultureflow.silver.cdc_change_history

        UNION ALL

        SELECT
            'event_engagement',
            COUNT(*)
        FROM cultureflow.gold.event_engagement

        UNION ALL

        SELECT
            'user_preferences',
            COUNT(*)
        FROM cultureflow.gold.user_preferences

        UNION ALL

        SELECT
            'daily_user_activity',
            COUNT(*)
        FROM cultureflow.gold.daily_user_activity
    """

    command = [
        "docker",
        "exec",
        "-e",
        "TRINO_PAGER=cat",
        "cultureflow-trino",
        "trino",
        "--output-format",
        "ALIGNED",
        "--execute",
        query
    ]

    record = {
        "stage": "final_validation",
        "status": "RUNNING",
        "started_at": utc_now().isoformat(),
        "completed_at": None,
        "duration_seconds": None,
        "return_code": None,
        "log_file": log_path.name
    }

    manifest["stages"].append(record)

    save_manifest(
        manifest_path,
        manifest
    )

    started = time.monotonic()

    try:

        with log_path.open(
            "w",
            encoding="utf-8"
        ) as output:

            result = subprocess.run(
                command,
                stdout=output,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=180
            )

        record["return_code"] = (
            result.returncode
        )

        if result.returncode != 0:

            raise RuntimeError(
                "FINAL_VALIDATION_FAILED"
            )

        print("\n===== FINAL TABLE COUNTS =====")

        print(
            log_path.read_text(
                encoding="utf-8"
            )
        )

        record["status"] = "SUCCESS"

    except BaseException as error:

        record["status"] = "FAILED"

        record["error_type"] = (
            type(error).__name__
        )

        raise

    finally:

        record["completed_at"] = (
            utc_now().isoformat()
        )

        record["duration_seconds"] = round(
            time.monotonic() - started,
            3
        )

        save_manifest(
            manifest_path,
            manifest
        )


# ==========================================
# 7. 전체 파이프라인 실행
# ==========================================

def run_pipeline():

    run_id = create_run_id()

    run_dir = LOG_ROOT / run_id

    run_dir.mkdir(
        parents=True,
        exist_ok=False
    )

    manifest_path = (
        run_dir / "manifest.json"
    )

    manifest = {
        "pipeline": "cultureflow_cdc",
        "run_id": run_id,
        "status": "RUNNING",
        "started_at": utc_now().isoformat(),
        "completed_at": None,
        "duration_seconds": None,
        "stages": []
    }

    started = time.monotonic()

    save_manifest(
        manifest_path,
        manifest
    )

    print("PIPELINE: cultureflow_cdc")
    print("RUN_ID:", run_id)
    print("LOG_DIRECTORY:", run_dir)

    try:

        for stage in STAGES:

            run_stage(
                stage,
                run_dir,
                manifest,
                manifest_path
            )

        run_validation(
            run_dir,
            manifest,
            manifest_path
        )

        manifest["status"] = "SUCCESS"

    except BaseException as error:

        manifest["status"] = "FAILED"

        manifest["error_type"] = (
            type(error).__name__
        )

        raise

    finally:

        manifest["completed_at"] = (
            utc_now().isoformat()
        )

        manifest["duration_seconds"] = round(
            time.monotonic() - started,
            3
        )

        save_manifest(
            manifest_path,
            manifest
        )

        successful = sum(
            stage["status"] == "SUCCESS"
            for stage in manifest["stages"]
        )

        print("\n===== CDC PIPELINE SUMMARY =====")

        print("RUN_ID:", run_id)

        print(
            "PIPELINE_STATUS:",
            manifest["status"]
        )

        print(
            "SUCCESSFUL_STAGES:",
            successful
        )

        print(
            "TOTAL_PLANNED_STAGES:",
            len(STAGES) + 1
        )

        print(
            "DURATION_SECONDS:",
            manifest["duration_seconds"]
        )

        print("MANIFEST:", manifest_path)

    print("[SUCCESS] CultureFlow CDC pipeline")


# ==========================================
# 8. 동시 실행 방지
# ==========================================

def main():

    parser = argparse.ArgumentParser()

    parser.parse_args()

    LOG_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )

    lock_path = (
        LOG_ROOT / ".pipeline.lock"
    )

    with lock_path.open("a+") as lock:

        try:

            fcntl.flock(
                lock.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB
            )

        except BlockingIOError:

            raise RuntimeError(
                "CDC_PIPELINE_ALREADY_RUNNING"
            )

        print("[PASS] CDC pipeline lock acquired")

        try:

            run_pipeline()

        finally:

            fcntl.flock(
                lock.fileno(),
                fcntl.LOCK_UN
            )


if __name__ == "__main__":
    main()
