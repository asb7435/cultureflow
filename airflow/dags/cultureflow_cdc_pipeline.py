import json
import math

from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

import pendulum

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.trigger import CronTriggerTimetable


RUNNER = "http://spark-runner:8088"

TOKEN_PATH = Path(
    "/opt/airflow/secrets/runner_token"
)

POOL = "cultureflow_spark"

JOBS = [
    "kafka_to_bronze",
    "bronze_to_silver_cdc",
    "silver_cdc_current_state",
    "build_event_engagement",
    "build_user_preferences",
    "build_daily_user_activity"
]


def validate_result(result, job_name, batch):

    if not isinstance(result, dict):

        raise RuntimeError("Invalid Runner response")

    expected = {
        "job_name": job_name,
        "run_id": batch["run_id"],
        "pipeline_run_id": batch["pipeline_run_id"],
        "status": "SUCCESS",
        "exit_code": 0
    }

    for key, value in expected.items():

        if result.get(key) != value:

            raise RuntimeError(
                f"Runner mismatch: {job_name}/{key}"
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

    return result


def execute_job(job_name, batch):

    with urlopen(
        RUNNER + "/health",
        timeout=10
    ) as response:

        health = json.load(response)

    if health.get("status") != "healthy":

        raise RuntimeError("Runner unhealthy")

    if health.get("busy") is not False:

        raise RuntimeError("RUNNER_BUSY")

    if health.get("version") != "2.0":

        raise RuntimeError("Runner version mismatch")

    token = TOKEN_PATH.read_text(
        encoding="utf-8"
    ).strip()

    if not token:

        raise RuntimeError("Missing Runner token")

    payload = {
        "job_name": job_name,
        "run_id": batch["run_id"],
        "pipeline_run_id": batch["pipeline_run_id"]
    }

    request = Request(
        RUNNER + "/jobs/run",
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
            timeout=660
        ) as response:

            result = json.load(response)

    except HTTPError as error:

        raise RuntimeError(
            f"Runner HTTP error: {job_name}/{error.code}"
        ) from None

    except (URLError, TimeoutError):

        raise RuntimeError(
            f"Runner connection error: {job_name}"
        ) from None

    validate_result(result, job_name, batch)

    print("RESULT:", json.dumps(result))

    return {
        **batch,
        "results": {
            **batch["results"],
            job_name: result
        }
    }


@dag(
    dag_id="cultureflow_cdc_pipeline",
    description="CultureFlow CDC Medallion Pipeline V1",
    start_date=pendulum.datetime(
        2026, 11, 29, 0, 0,
        tz="Asia/Seoul"
    ),
    schedule=CronTriggerTimetable(
        "*/15 * * * *",
        timezone="Asia/Seoul",
        run_immediately=False
    ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "cultureflow",
        "retries": 0,
        "execution_timeout": timedelta(minutes=12)
    },
    tags=[
        "cultureflow",
        "cdc",
        "kafka",
        "iceberg",
        "micro-batch"
    ]
)
def cultureflow_cdc_pipeline():

    @task
    def initialize_cdc():

        context = get_current_context()

        pipeline_run_id = context["run_id"]

        prefix = next(
            (
                value
                for value in (
                    "manual__",
                    "scheduled__"
                )
                if pipeline_run_id.startswith(value)
            ),
            None
        )

        if prefix is None:

            raise RuntimeError(
                "Unsupported DAG run type"
            )

        timestamp = datetime.fromisoformat(
            pipeline_run_id[len(prefix):].replace(
                "Z", "+00:00"
            )
        )

        if timestamp.tzinfo is None:

            raise RuntimeError("Missing timezone")

        run_id = timestamp.astimezone(
            timezone.utc
        ).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        batch = {
            "run_id": run_id,
            "pipeline_run_id": pipeline_run_id,
            "results": {}
        }

        print("CDC_RUN_ID:", run_id)

        return batch

    @task(pool=POOL)
    def kafka_to_bronze(batch):

        return execute_job(
            "kafka_to_bronze", batch
        )

    @task(pool=POOL)
    def bronze_to_silver_cdc(batch):

        return execute_job(
            "bronze_to_silver_cdc", batch
        )

    @task(pool=POOL)
    def silver_cdc_current_state(batch):

        return execute_job(
            "silver_cdc_current_state", batch
        )

    @task(pool=POOL)
    def build_event_engagement(batch):

        return execute_job(
            "build_event_engagement", batch
        )

    @task(pool=POOL)
    def build_user_preferences(batch):

        return execute_job(
            "build_user_preferences", batch
        )

    @task(pool=POOL)
    def build_daily_user_activity(batch):

        return execute_job(
            "build_daily_user_activity", batch
        )

    @task
    def validate_execution(batch):

        results = batch["results"]

        assert set(results) == set(JOBS)

        total_seconds = 0

        for job in JOBS:

            result = validate_result(
                results[job], job, batch
            )

            total_seconds += result[
                "duration_seconds"
            ]

            print("[PASS]", job)

        summary = {
            "run_id": batch["run_id"],
            "pipeline_run_id": batch["pipeline_run_id"],
            "status": "SUCCESS",
            "completed_jobs": len(JOBS),
            "spark_job_seconds": round(
                total_seconds, 3
            )
        }

        print(json.dumps(summary, indent=2))

        print(
            "[SUCCESS] CDC DAG execution"
        )

        return summary

    batch = initialize_cdc()
    bronze = kafka_to_bronze(batch)
    history = bronze_to_silver_cdc(bronze)
    current = silver_cdc_current_state(history)
    engagement = build_event_engagement(current)
    preferences = build_user_preferences(engagement)
    daily = build_daily_user_activity(preferences)

    validate_execution(daily)


cultureflow_cdc_pipeline()
