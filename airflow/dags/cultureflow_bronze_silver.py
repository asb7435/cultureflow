import json
import math
import re

from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

import pendulum

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.trigger import CronTriggerTimetable


INGESTION_RUNNER = "http://ingestion-runner:8088"
SPARK_RUNNER = "http://spark-runner:8088"
VECTOR_RUNNER = "http://vector-runner:8088"

TOKEN_PATH = Path("/opt/airflow/secrets/runner_token")

KST = timezone(timedelta(hours=9))

HTTP_TIMEOUT = 660
RETRY_COUNT = 2
RETRY_DELAY = timedelta(minutes=5)
TASK_TIMEOUT = timedelta(minutes=12)

SPARK_POOL = "cultureflow_spark"

JOB_DEFINITIONS = {
    "collection": {
        "job_name": "collect_seoul_events",
        "runner": INGESTION_RUNNER,
        "check_date": False
    },
    "bronze": {
        "job_name": "upload_bronze",
        "runner": INGESTION_RUNNER,
        "check_date": False
    },
    "silver": {
        "job_name": "bronze_to_silver",
        "runner": SPARK_RUNNER,
        "check_date": True
    },
    "gold": {
        "job_name": "silver_to_gold",
        "runner": SPARK_RUNNER,
        "check_date": True
    },
    "statistics": {
        "job_name": "build_gold_statistics",
        "runner": SPARK_RUNNER,
        "check_date": True
    },
    "vectors": {
        "job_name": "sync_gold_events",
        "runner": VECTOR_RUNNER,
        "check_date": False
    }
}


def build_batch_metadata(pipeline_run_id):

    prefix = next(
        (
            value
            for value in ("manual__", "scheduled__")
            if pipeline_run_id.startswith(value)
        ),
        None
    )

    if prefix is None:
        raise ValueError("Unsupported DAG run type")

    execution_time = datetime.fromisoformat(
        pipeline_run_id[len(prefix):].replace(
            "Z", "+00:00"
        )
    )

    if execution_time.tzinfo is None:
        raise ValueError("Missing timezone")

    execution_time = execution_time.astimezone(
        timezone.utc
    )

    as_of_date = execution_time.astimezone(
        KST
    ).date().isoformat()

    return {
        "run_id": execution_time.strftime(
            "%Y%m%dT%H%M%S%fZ"
        ),
        "pipeline_run_id": pipeline_run_id,
        "run_type": prefix.rstrip("_"),
        "ingest_date": as_of_date,
        "as_of_date": as_of_date
    }


def validate_runner_result(result, job_key, batch):

    definition = JOB_DEFINITIONS[job_key]

    expected = {
        "job_name": definition["job_name"],
        "run_id": batch["run_id"],
        "pipeline_run_id": batch["pipeline_run_id"],
        "status": "SUCCESS",
        "exit_code": 0
    }

    if definition["check_date"]:
        expected["as_of_date"] = batch["as_of_date"]

    if not isinstance(result, dict):
        raise RuntimeError("Invalid Runner response")

    for key, value in expected.items():

        if result.get(key) != value:

            raise RuntimeError(
                f"Runner mismatch: {job_key}/{key}"
            )

    if type(result.get("exit_code")) is not int:
        raise RuntimeError("Invalid exit code")

    duration = result.get("duration_seconds")

    if (
        not isinstance(duration, (int, float))
        or isinstance(duration, bool)
        or not math.isfinite(duration)
        or duration < 0
    ):
        raise RuntimeError("Invalid duration")

    if job_key == "vectors":

        if result.get("timed_out") is not False:

            raise RuntimeError(
                "Vector Runner timed out"
            )

        output = result.get("stdout_tail")

        if not isinstance(output, str):

            raise RuntimeError(
                "Missing vector execution output"
            )

        required_markers = {
            "[PASS] Full index reconciliation",
            "[SUCCESS] Production vector sync",
            "[SUCCESS] Vector runner job",
            f"VERIFIED_GOLD_RUN_ID: {batch['run_id']}"
        }

        output_lines = {
            line.strip()
            for line in output.splitlines()
        }

        missing = required_markers - output_lines

        if missing:

            raise RuntimeError(
                "Missing vector validation markers: "
                + ", ".join(sorted(missing))
            )

    return result


def check_runner_health(base_url):

    with urlopen(
        base_url + "/health",
        timeout=10
    ) as response:

        health = json.load(response)

    if health.get("status") != "healthy":
        raise RuntimeError("Runner unhealthy")

    if health.get("busy") is not False:
        raise RuntimeError("RUNNER_BUSY")

    if (
        base_url == SPARK_RUNNER
        and health.get("version") != "2.0"
    ):
        raise RuntimeError("Runner version mismatch")

    if base_url == VECTOR_RUNNER:

        if health.get("service") != "vector-runner":

            raise RuntimeError(
                "Invalid Vector Runner service"
            )

        if health.get("version") != "1.0":

            raise RuntimeError(
                "Vector Runner version mismatch"
            )

        if "sync_gold_events" not in health.get(
            "allowed_jobs", []
        ):

            raise RuntimeError(
                "Vector job unavailable"
            )

    print("[PASS] Runner health:", health["service"])


def call_runner(job_key, batch):

    definition = JOB_DEFINITIONS[job_key]

    check_runner_health(definition["runner"])

    token = TOKEN_PATH.read_text(
        encoding="utf-8"
    ).strip()

    if not token:
        raise RuntimeError("Missing Runner token")

    payload = {
        "job_name": definition["job_name"],
        "run_id": batch["run_id"],
        "pipeline_run_id": batch["pipeline_run_id"]
    }

    request = Request(
        definition["runner"] + "/jobs/run",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}"
        },
        method="POST"
    )

    print("REQUEST:", json.dumps(payload))

    try:

        with urlopen(
            request,
            timeout=HTTP_TIMEOUT
        ) as response:

            result = json.load(response)

    except HTTPError as error:

        raise RuntimeError(
            f"Runner HTTP error: {job_key}/{error.code}"
        ) from None

    except (URLError, TimeoutError):

        raise RuntimeError(
            f"Runner connection error: {job_key}"
        ) from None

    validate_runner_result(result, job_key, batch)

    print("RESULT:", json.dumps(result))

    return {
        **batch,
        job_key: result
    }


@dag(
    dag_id="cultureflow_bronze_silver",
    description=(
        "CultureFlow Scheduled Medallion "
        "and Vector Pipeline V3.2"
    ),
    start_date=pendulum.datetime(
        2026, 11, 29, 6, 0,
        tz="Asia/Seoul"
    ),
    schedule=CronTriggerTimetable(
        "0 6 * * *",
        timezone="Asia/Seoul",
        run_immediately=False
    ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "cultureflow",
        "retries": 0,
        "retry_delay": RETRY_DELAY,
        "execution_timeout": TASK_TIMEOUT
    },
    tags=[
        "cultureflow",
        "bronze",
        "silver",
        "gold",
        "vector",
        "scheduled",
        "v3"
    ]
)
def cultureflow_bronze_silver():

    @task
    def initialize_batch():

        context = get_current_context()

        return build_batch_metadata(
            context["run_id"]
        )

    @task(retries=RETRY_COUNT)
    def collect_seoul_events(batch):

        return call_runner("collection", batch)

    @task(retries=RETRY_COUNT)
    def upload_bronze(batch):

        return call_runner("bronze", batch)

    @task(pool=SPARK_POOL)
    def bronze_to_silver(batch):

        return call_runner("silver", batch)

    @task(pool=SPARK_POOL)
    def silver_to_gold(batch):

        return call_runner("gold", batch)

    @task(pool=SPARK_POOL)
    def build_gold_statistics(batch):

        return call_runner("statistics", batch)

    @task(retries=RETRY_COUNT)
    def sync_gold_vectors(batch):

        return call_runner("vectors", batch)

    @task
    def validate_pipeline(batch):

        if not re.fullmatch(
            r"[0-9]{8}T[0-9]{12}Z",
            batch["run_id"]
        ):
            raise RuntimeError("Invalid batch ID")

        total_job_seconds = 0

        for job_key in JOB_DEFINITIONS:

            result = validate_runner_result(
                batch.get(job_key),
                job_key,
                batch
            )

            total_job_seconds += result[
                "duration_seconds"
            ]

            print(
                "[PASS]",
                JOB_DEFINITIONS[job_key]["job_name"]
            )

        summary = {
            **batch,
            "status": "SUCCESS",
            "total_job_seconds": round(
                total_job_seconds, 3
            ),
            "completed_job_count": len(
                JOB_DEFINITIONS
            ),
            "vector_sync_status": "SUCCESS"
        }

        print(json.dumps(summary, indent=2))

        print(
            "[SUCCESS] CultureFlow "
            "Scheduled Pipeline completed"
        )

        return summary

    batch = initialize_batch()
    collected = collect_seoul_events(batch)
    bronze = upload_bronze(collected)
    silver = bronze_to_silver(bronze)
    gold = silver_to_gold(silver)
    statistics = build_gold_statistics(gold)
    vectors = sync_gold_vectors(statistics)

    validate_pipeline(vectors)


cultureflow_bronze_silver()
