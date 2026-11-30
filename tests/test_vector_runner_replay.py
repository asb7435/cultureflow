import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))

import index_gold_events as base
import sync_gold_events as sync


SCHEDULER = "cultureflow-airflow-scheduler"

REPORT_PATH = (
    ROOT
    / "docs/profiling/vector_runner_replay_report.json"
)


def snapshot():

    points = base.scroll_points(
        with_vectors=True
    )

    canonical = json.dumps(
        points,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    fingerprint = hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()

    return {
        "count": len(points),
        "fingerprint": fingerprint,
        "points": points
    }


def execute_runner(run_id, pipeline_run_id, as_of_date):

    code = r'''
import sys
import json
import importlib.util

path = (
    "/opt/airflow/dags/"
    "cultureflow_bronze_silver.py"
)

spec = importlib.util.spec_from_file_location(
    "cultureflow_vector_live_test",
    path
)

module = importlib.util.module_from_spec(spec)

sys.modules[spec.name] = module

spec.loader.exec_module(module)

batch = {
    "run_id": sys.argv[1],
    "pipeline_run_id": sys.argv[2],
    "as_of_date": sys.argv[3]
}

result = module.call_runner(
    "vectors",
    batch
)

module.validate_runner_result(
    result["vectors"],
    "vectors",
    batch
)

print(
    "VECTOR_RESULT_JSON:",
    json.dumps(
        result["vectors"],
        ensure_ascii=False
    )
)
'''

    process = subprocess.run(
        [
            "docker", "exec",
            SCHEDULER,
            "python", "-u", "-c", code,
            run_id,
            pipeline_run_id,
            as_of_date
        ],
        capture_output=True,
        text=True,
        timeout=690
    )

    if process.returncode != 0:

        print(process.stdout)
        print(process.stderr)

        raise RuntimeError(
            "VECTOR_RUNNER_EXECUTION_FAILED"
        )

    prefix = "VECTOR_RESULT_JSON:"

    matches = [
        line[len(prefix):].strip()

        for line in process.stdout.splitlines()

        if line.startswith(prefix)
    ]

    assert len(matches) == 1

    result = json.loads(matches[0])

    print(
        "RUNNER_STATUS:", result["status"]
    )

    print(
        "RUNNER_DURATION_SECONDS:",
        result["duration_seconds"]
    )

    print(
        "VERIFIED_RUN_ID:",
        result["run_id"]
    )

    print("===== VECTOR EXECUTION OUTPUT =====")

    print(result["stdout_tail"])

    return result


def validate_result(
    result,
    run_id,
    pipeline_run_id
):

    assert result["status"] == "SUCCESS"

    assert result["exit_code"] == 0

    assert result["timed_out"] is False

    assert result["job_name"] == (
        "sync_gold_events"
    )

    assert result["run_id"] == run_id

    assert result["pipeline_run_id"] == (
        pipeline_run_id
    )

    lines = {
        line.strip()

        for line in
        result["stdout_tail"].splitlines()
    }

    required = {
        "[PASS] Full index reconciliation",
        "[SUCCESS] Production vector sync",
        "[SUCCESS] Vector runner job",
        f"VERIFIED_GOLD_RUN_ID: {run_id}"
    }

    assert required <= lines


def compare_points(before, after):

    before_points = before["points"]

    after_points = after["points"]

    missing = set(before_points) - set(after_points)

    added = set(after_points) - set(before_points)

    common = set(before_points) & set(after_points)

    vector_changes = 0

    payload_changes = 0

    for point_id in common:

        old = before_points[point_id]

        new = after_points[point_id]

        if old["vector"] != new["vector"]:

            vector_changes += 1

        if old["payload"] != new["payload"]:

            payload_changes += 1

    return {
        "inserted": len(added),
        "deleted": len(missing),
        "vector_changes": vector_changes,
        "payload_changes": payload_changes,
        "point_count": after["count"],
        "fingerprint_match": (
            before["fingerprint"]
            == after["fingerprint"]
        )
    }


def main():

    started = time.monotonic()

    # TC01: 현재 Gold 배치 버전 확인

    events = base.read_gold_events()

    assert events

    run_ids = {
        row["gold_run_id"]
        for row in events
    }

    dates = {
        row["as_of_date"]
        for row in events
    }

    assert len(run_ids) == 1

    assert len(dates) == 1

    run_id = next(iter(run_ids))

    as_of_date = next(iter(dates))

    source_fingerprint = (
        sync.source_fingerprint(events)
    )

    pipeline_run_id = (
        f"vector_replay_test__{run_id}"
    )

    print("[PASS] TC01 Current Gold batch")

    print("GOLD_RUN_ID:", run_id)
    print("AS_OF_DATE:", as_of_date)
    print("GOLD_ROWS:", len(events))

    # TC02: 기존 운영 인덱스 기준 상태

    before = snapshot()

    assert before["count"] > 0

    print("[PASS] TC02 Initial vector snapshot")

    print(
        "BEFORE_POINTS:",
        before["count"]
    )

    print(
        "BEFORE_FINGERPRINT:",
        before["fingerprint"]
    )

    # TC03: 실제 Airflow -> Runner 호출

    first = execute_runner(
        run_id,
        pipeline_run_id,
        as_of_date
    )

    validate_result(
        first,
        run_id,
        pipeline_run_id
    )

    print("[PASS] TC03 First live runner execution")

    # TC04: 1차 동기화 후 전체 정합성

    current = base.read_gold_events()

    assert (
        sync.source_fingerprint(current)
        == source_fingerprint
    ), "GOLD_CHANGED_DURING_TEST"

    digest = base.validate_model()

    documents = base.build_documents(
        current,
        digest
    )

    count = base.reconcile(documents)

    assert count == len(events)

    after_first = snapshot()

    first_changes = compare_points(
        before,
        after_first
    )

    print("[PASS] TC04 First reconciliation")

    print(
        "FIRST_CHANGES:",
        json.dumps(first_changes)
    )

    # TC05: 동일 배치 재실행

    second = execute_runner(
        run_id,
        pipeline_run_id,
        as_of_date
    )

    validate_result(
        second,
        run_id,
        pipeline_run_id
    )

    print("[PASS] TC05 Same batch replay")

    # TC06: 원천 데이터 변경 여부 확인

    current = base.read_gold_events()

    assert (
        sync.source_fingerprint(current)
        == source_fingerprint
    ), "GOLD_CHANGED_DURING_REPLAY"

    print("[PASS] TC06 Source fingerprint stable")

    # TC07: Point ID 변경 여부

    after_second = snapshot()

    replay_changes = compare_points(
        after_first,
        after_second
    )

    assert replay_changes["inserted"] == 0

    assert replay_changes["deleted"] == 0

    print("[PASS] TC07 No replay insert/delete")

    # TC08: 기존 벡터 보존

    assert replay_changes[
        "vector_changes"
    ] == 0

    print("[PASS] TC08 Vector preservation")

    # TC09: Payload 및 indexed_at 보존

    assert replay_changes[
        "payload_changes"
    ] == 0

    print("[PASS] TC09 Payload preservation")

    # TC10: 전체 Fingerprint 일치

    assert replay_changes[
        "fingerprint_match"
    ]

    print("[PASS] TC10 Replay fingerprint identical")

    # TC11: 최종 전체 인덱스 정합성

    final_documents = base.build_documents(
        current,
        digest
    )

    final_count = base.reconcile(
        final_documents
    )

    assert final_count == len(events)

    print("[PASS] TC11 Final index reconciliation")

    summary = {
        "task": "TASK-047-05",
        "status": "PASS",
        "test_cases": 11,
        "passed": 11,
        "failed": 0,
        "gold_run_id": run_id,
        "as_of_date": as_of_date,
        "gold_rows": len(events),
        "qdrant_points": final_count,
        "source_fingerprint": source_fingerprint,
        "first_execution_seconds":
            first["duration_seconds"],
        "replay_execution_seconds":
            second["duration_seconds"],
        "first_changes": first_changes,
        "replay_changes": replay_changes,
        "first_fingerprint":
            after_first["fingerprint"],
        "replay_fingerprint":
            after_second["fingerprint"],
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT_PATH.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== VECTOR RUNNER REPLAY SUMMARY =====")
    print("TEST_CASES: 11")
    print("PASSED: 11")
    print("FAILED: 0")
    print("LIVE_RUNNER: PASS")
    print("BATCH_VERSION: PASS")
    print("SOURCE_STABILITY: PASS")
    print("REPLAY_INSERTED:", replay_changes["inserted"])
    print("REPLAY_DELETED:", replay_changes["deleted"])
    print("REPLAY_VECTOR_CHANGES:", replay_changes["vector_changes"])
    print("REPLAY_PAYLOAD_CHANGES:", replay_changes["payload_changes"])
    print("REPLAY_FINGERPRINT: PASS")
    print("FINAL_RECONCILIATION: PASS")
    print("GOLD_ROWS:", len(events))
    print("QDRANT_POINTS:", final_count)
    print("TOTAL_DURATION_SECONDS:", summary["duration_seconds"])
    print("REPORT:", REPORT_PATH)

    print("[SUCCESS] Vector Runner replay validation")


if __name__ == "__main__":

    main()
