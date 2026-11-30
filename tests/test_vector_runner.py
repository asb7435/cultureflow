import sys
import json
import time
import fcntl
import subprocess

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

CONTAINER = "cultureflow-vector-runner"


def docker_python(code):

    result = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", code
        ],
        capture_output=True,
        text=True,
        timeout=180
    )

    if result.returncode != 0:

        print(result.stdout)

        print(result.stderr)

        raise RuntimeError(
            "CONTAINER_TEST_FAILED"
        )

    return result.stdout


def inspect_container():

    data = subprocess.check_output(
        [
            "docker", "inspect", CONTAINER
        ],
        text=True
    )

    return json.loads(data)[0]


def main():

    # TC01: 컨테이너 Health Check

    deadline = time.monotonic() + 90

    while True:

        info = inspect_container()

        health = info["State"].get(
            "Health", {}
        ).get("Status")

        if health == "healthy":

            break

        assert time.monotonic() < deadline, (
            "RUNNER_HEALTH_TIMEOUT"
        )

        time.sleep(2)

    print("[PASS] TC01 Runner healthy")

    # TC02: 외부 포트 및 Docker Socket 미노출

    assert not info["HostConfig"][
        "PortBindings"
    ]

    assert not any(
        "/var/run/docker.sock"
        in mount["Destination"]
        for mount in info["Mounts"]
    )

    print("[PASS] TC02 Runtime isolation")

    # TC03: Airflow에서 Runner 접근

    result = subprocess.check_output(
        [
            "docker", "exec",
            "cultureflow-airflow-scheduler",
            "python", "-c",
            """
import json
import urllib.request

with urllib.request.urlopen(
    "http://vector-runner:8088/health",
    timeout=10
) as response:

    data = json.load(response)

assert data["status"] == "healthy"
assert data["service"] == "vector-runner"

print(json.dumps(data))
"""
        ],
        text=True,
        timeout=30
    )

    print("[PASS] TC03 Airflow runner connectivity")

    print(result.strip())

    # TC04: Trino 내부 통신

    output = docker_python(
        """
import sys

sys.path.insert(
    0,
    "/opt/cultureflow/src/rag"
)

import index_gold_events as base

rows = base.read_gold_events()

assert rows

print("CONTAINER_GOLD_ROWS:", len(rows))
"""
    )

    print("[PASS] TC04 Internal Trino connection")
    print(output.strip())

    # TC05: Qdrant 및 Ollama 내부 통신

    output = docker_python(
        """
import sys

sys.path.insert(
    0,
    "/opt/cultureflow/src/rag"
)

import index_gold_events as base

digest = base.validate_model()

assert digest

result = base.qdrant(
    "POST",
    base.COLLECTION_PATH + "/points/count",
    {"exact": True}
)

assert result["result"]["count"] > 0

print(
    "QDRANT_POINTS:",
    result["result"]["count"]
)
"""
    )

    print("[PASS] TC05 Qdrant and Ollama connectivity")
    print(output.strip())

    # TC06: 인증 및 Job Allowlist 검증

    docker_python(
        """
import requests

from pathlib import Path

token = Path(
    "/run/secrets/runner_token"
).read_text().strip()

url = "http://127.0.0.1:8088/jobs/run"

headers = {
    "Authorization": f"Bearer {token}"
}

assert requests.post(
    url,
    json={},
    timeout=5
).status_code == 401

assert requests.post(
    url,
    json={
        "job_name": "arbitrary_command",
        "run_id": "20261128T210000000000Z",
        "pipeline_run_id": "test"
    },
    headers=headers,
    timeout=5
).status_code == 400

assert requests.post(
    url,
    json={
        "job_name": "sync_gold_events",
        "run_id": "invalid",
        "pipeline_run_id": "test"
    },
    headers=headers,
    timeout=5
).status_code == 400
"""
    )

    print("[PASS] TC06 Authentication and allowlist")

    # TC07: Host ↔ Container 공유 잠금 검증

    lock_path = (
        ROOT
        / "docs/profiling/.vector_sync.lock"
    )

    with lock_path.open("a+") as lock:

        fcntl.flock(
            lock,
            fcntl.LOCK_EX
            | fcntl.LOCK_NB
        )

        docker_python(
            """
import sys

sys.path.insert(
    0,
    "/opt/cultureflow/src/rag"
)

import sync_gold_events as sync

try:

    sync.sync_production()

except RuntimeError as error:

    assert str(error) == (
        "VECTOR_SYNC_ALREADY_RUNNING"
    )

else:

    raise AssertionError(
        "SHARED_LOCK_NOT_ENFORCED"
    )
"""
        )

    print("[PASS] TC07 Shared host/container lock")

    # TC08: 잘못된 Gold 배치 요청 차단
    # 실제 벡터 쓰기 이전에 실패해야 한다.

    docker_python(
        """
import subprocess
import sys

result = subprocess.run(
    [
        sys.executable,
        "/opt/cultureflow/src/runner/vector_job.py",
        "--expected-run-id",
        "19000101T000000000000Z"
    ],
    capture_output=True,
    text=True,
    timeout=60
)

assert result.returncode != 0

assert "GOLD_RUN_ID_MISMATCH" in (
    result.stderr
)
"""
    )

    print("[PASS] TC08 Stale Gold batch rejected")

    # TC09: 운영 인덱스 읽기 전용 정합성 검증

    output = docker_python(
        """
import sys

sys.path.insert(
    0,
    "/opt/cultureflow/src/rag"
)

import index_gold_events as base

events = base.read_gold_events()

digest = base.validate_model()

documents = base.build_documents(
    events,
    digest
)

count = base.reconcile(documents)

assert count == len(events)

print("VERIFIED_POINTS:", count)
"""
    )

    print("[PASS] TC09 Container index reconciliation")
    print(output.strip())

    print("\n===== VECTOR RUNNER SUMMARY =====")
    print("TEST_CASES: 9")
    print("PASSED: 9")
    print("FAILED: 0")
    print("RUNNER_HEALTH: PASS")
    print("NETWORK_ISOLATION: PASS")
    print("AIRFLOW_CONNECTIVITY: PASS")
    print("TRINO_CONNECTIVITY: PASS")
    print("QDRANT_CONNECTIVITY: PASS")
    print("OLLAMA_CONNECTIVITY: PASS")
    print("AUTHENTICATION: PASS")
    print("SHARED_LOCK: PASS")
    print("BATCH_VERSION_GUARD: PASS")
    print("INDEX_RECONCILIATION: PASS")
    print("[SUCCESS] Vector Runner validation")


if __name__ == "__main__":

    main()
