import json
import subprocess


SCHEDULER = "cultureflow-airflow-scheduler"


def main():

    code = r'''
import sys
import json
import importlib.util

from copy import deepcopy
from unittest.mock import patch, MagicMock


path = (
    "/opt/airflow/dags/"
    "cultureflow_bronze_silver.py"
)

spec = importlib.util.spec_from_file_location(
    "cultureflow_batch_test",
    path
)

module = importlib.util.module_from_spec(spec)

sys.modules[spec.name] = module

spec.loader.exec_module(module)

dag = module.cultureflow_bronze_silver()


# TC01: DAG Job 정의

assert len(module.JOB_DEFINITIONS) == 6

assert module.JOB_DEFINITIONS["vectors"] == {
    "job_name": "sync_gold_events",
    "runner": "http://vector-runner:8088",
    "check_date": False
}

print("[PASS] TC01 Vector job definition")


# TC02: DAG Task 구성

expected_tasks = [
    "initialize_batch",
    "collect_seoul_events",
    "upload_bronze",
    "bronze_to_silver",
    "silver_to_gold",
    "build_gold_statistics",
    "sync_gold_vectors",
    "validate_pipeline"
]

assert set(dag.task_ids) == set(expected_tasks)

assert len(dag.task_ids) == 8

print("[PASS] TC02 Eight DAG tasks")


# TC03: Task 의존 관계

for upstream, downstream in zip(
    expected_tasks,
    expected_tasks[1:]
):

    assert dag.get_task(
        upstream
    ).downstream_task_ids == {downstream}

assert not dag.get_task(
    "validate_pipeline"
).downstream_task_ids

print("[PASS] TC03 Full DAG dependency chain")


# TC04: 기존 스케줄 및 동시 실행 정책 유지

assert dag.max_active_runs == 1

assert dag.max_active_tasks == 1

assert dag.catchup is False

assert "0 6 * * *" in dag.timetable.summary

print("[PASS] TC04 Existing scheduling policy")


# TC05: Vector Task 재시도 및 Timeout

vector_task = dag.get_task(
    "sync_gold_vectors"
)

assert vector_task.retries == 2

assert vector_task.retry_delay.total_seconds() == 300

assert (
    vector_task.execution_timeout.total_seconds()
    == 720
)

print("[PASS] TC05 Retry and timeout policy")


# TC06: 배치 ID 생성 및 일관성

batch = module.build_batch_metadata(
    "scheduled__2026-11-29T21:00:00+00:00"
)

assert batch["run_id"] == (
    "20261129T210000000000Z"
)

assert batch["as_of_date"] == "2026-11-30"

print("[PASS] TC06 Batch metadata consistency")


# TC07: 정상 Vector Runner 응답 검증

result = {
    "job_name": "sync_gold_events",
    "run_id": batch["run_id"],
    "pipeline_run_id": batch["pipeline_run_id"],
    "status": "SUCCESS",
    "exit_code": 0,
    "timed_out": False,
    "duration_seconds": 3.5,
    "stdout_tail": "\n".join([
        "[PASS] Full index reconciliation",
        "[SUCCESS] Production vector sync",
        f"VERIFIED_GOLD_RUN_ID: {batch['run_id']}",
        "[SUCCESS] Vector runner job"
    ])
}

assert module.validate_runner_result(
    result,
    "vectors",
    batch
) == result

print("[PASS] TC07 Valid vector response")


def must_reject(response):

    try:

        module.validate_runner_result(
            response,
            "vectors",
            batch
        )

    except RuntimeError:

        return

    raise AssertionError(
        "INVALID_RESPONSE_ACCEPTED"
    )


# TC08: 배치 ID 및 Job 불일치 차단

for key, value in (
    ("run_id", "19000101T000000000000Z"),
    ("pipeline_run_id", "wrong"),
    ("job_name", "wrong")
):

    invalid = deepcopy(result)

    invalid[key] = value

    must_reject(invalid)

print("[PASS] TC08 Runner identity validation")


# TC09: 실패 및 Timeout 응답 차단

for key, value in (
    ("status", "FAILED"),
    ("exit_code", 1),
    ("timed_out", True),
    ("duration_seconds", -1),
    ("duration_seconds", float("nan"))
):

    invalid = deepcopy(result)

    invalid[key] = value

    must_reject(invalid)

print("[PASS] TC09 Failure and timeout rejection")


# TC10: 벡터 정합성 증적 누락 차단

for marker in result["stdout_tail"].splitlines():

    invalid = deepcopy(result)

    invalid["stdout_tail"] = "\n".join(
        line
        for line in result["stdout_tail"].splitlines()
        if line != marker
    )

    must_reject(invalid)

print("[PASS] TC10 Missing reconciliation rejection")


# TC11: Runner 호출 및 XCom 메타데이터 전달
# 실제 쓰기 작업은 실행하지 않고 HTTP 응답을 모의한다.

mock_response = MagicMock()

mock_response.__enter__.return_value = (
    mock_response
)

mock_response.read.return_value = (
    json.dumps(result).encode("utf-8")
)

with (
    patch.object(
        module,
        "check_runner_health"
    ) as health,

    patch.object(
        module,
        "urlopen",
        return_value=mock_response
    ) as request,

    patch.object(
        module,
        "TOKEN_PATH"
    ) as token_path
):

    token_path.read_text.return_value = (
        "synthetic-test-token"
    )

    upstream = {
        **batch,
        "statistics": {
            "status": "SUCCESS"
        }
    }

    output = module.call_runner(
        "vectors",
        upstream
    )

    assert output["vectors"] == result

    assert output["statistics"] == (
        upstream["statistics"]
    )

    assert output["run_id"] == batch["run_id"]

    health.assert_called_once_with(
        module.VECTOR_RUNNER
    )

    sent = request.call_args.args[0]

    payload = json.loads(sent.data)

    assert payload == {
        "job_name": "sync_gold_events",
        "run_id": batch["run_id"],
        "pipeline_run_id": batch["pipeline_run_id"]
    }

    assert sent.full_url == (
        "http://vector-runner:8088/jobs/run"
    )

print("[PASS] TC11 Runner request and XCom propagation")


# TC12: 실제 Vector Runner Health Check

module.check_runner_health(
    module.VECTOR_RUNNER
)

print("[PASS] TC12 Live Runner health")

print("\n===== VECTOR DAG SUMMARY =====")
print("TEST_CASES: 12")
print("PASSED: 12")
print("FAILED: 0")
print("DAG_TASKS:", len(dag.task_ids))
print("RUNNER_JOBS:", len(module.JOB_DEFINITIONS))
print("DEPENDENCY_CHAIN: PASS")
print("BATCH_VERSION: PASS")
print("RETRY_POLICY: PASS")
print("FAILURE_REJECTION: PASS")
print("RECONCILIATION_GUARD: PASS")
print("XCOM_PROPAGATION: PASS")
print("RUNNER_HEALTH: PASS")
print("[SUCCESS] Vector DAG integration")
'''

    result = subprocess.run(
        [
            "docker", "exec",
            SCHEDULER,
            "python", "-u", "-c", code
        ],
        text=True,
        capture_output=True,
        timeout=120
    )

    print(result.stdout)

    if result.returncode != 0:

        print(result.stderr)

        raise RuntimeError(
            "DAG_INTEGRATION_TEST_FAILED"
        )


if __name__ == "__main__":

    main()
