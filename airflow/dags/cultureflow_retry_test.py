import json

from datetime import datetime, timezone, timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="cultureflow_retry_test",
    description="CultureFlow Scheduler Retry Integration Test",
    start_date=pendulum.datetime(
        2026, 11, 28,
        tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "cultureflow",
        "retries": 0,
        "execution_timeout": timedelta(minutes=2)
    },
    tags=[
        "cultureflow",
        "test",
        "retry"
    ]
)
def cultureflow_retry_test():

    @task
    def initialize_batch():

        context = get_current_context()
        pipeline_run_id = context["run_id"]

        if not pipeline_run_id.startswith("manual__"):
            raise RuntimeError(
                "수동 실행만 지원합니다."
            )

        timestamp = datetime.fromisoformat(
            pipeline_run_id[len("manual__"):]
            .replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            raise RuntimeError("Timezone 누락")

        timestamp = timestamp.astimezone(
            timezone.utc
        )

        batch = {
            "run_id": timestamp.strftime(
                "%Y%m%dT%H%M%S%fZ"
            ),
            "pipeline_run_id": pipeline_run_id
        }

        print(json.dumps(batch, indent=2))

        return batch


    @task(
        retries=2,
        retry_delay=timedelta(seconds=10)
    )
    def simulate_failure_and_retry(batch):

        context = get_current_context()
        attempt = context["ti"].try_number

        print("RUN_ID:", batch["run_id"])
        print("PIPELINE_RUN_ID:", batch["pipeline_run_id"])
        print("ATTEMPT:", attempt)

        if attempt == 1:

            print("[TEST] Intentional failure")

            raise RuntimeError(
                "TEST_TRANSIENT_FAILURE"
            )

        if attempt != 2:

            raise RuntimeError(
                f"Unexpected attempt: {attempt}"
            )

        print("[PASS] Retry succeeded")

        return {
            **batch,
            "attempt": attempt,
            "status": "SUCCESS"
        }


    @task
    def validate_retry(original, result):

        assert result["status"] == "SUCCESS"

        assert result["attempt"] == 2

        assert (
            original["run_id"]
            == result["run_id"]
        )

        assert (
            original["pipeline_run_id"]
            == result["pipeline_run_id"]
        )

        print("[PASS] Retry attempt validation")
        print("[PASS] Stable batch identity")
        print("[SUCCESS] Airflow retry test completed")

        return result


    batch = initialize_batch()

    result = simulate_failure_and_retry(batch)

    validate_retry(batch, result)


cultureflow_retry_test()
