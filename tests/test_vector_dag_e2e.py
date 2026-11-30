import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime, timezone
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))

import index_gold_events as base
import sync_gold_events as sync

from feature_repository import FeatureRepository


SCHEDULER = "cultureflow-airflow-scheduler"

DAG_ID = "cultureflow_bronze_silver"

TIMEOUT_SECONDS = 2400

POLL_SECONDS = 15

REPORT_DIR = ROOT / "docs/profiling"

FEATURES = FeatureRepository()

EXPECTED_TASKS = [
    "initialize_batch",
    "collect_seoul_events",
    "upload_bronze",
    "bronze_to_silver",
    "silver_to_gold",
    "build_gold_statistics",
    "sync_gold_vectors",
    "validate_pipeline"
]


def airflow(*arguments):

    result = subprocess.run(
        [
            "docker", "exec",
            SCHEDULER,
            "airflow",
            *arguments
        ],
        capture_output=True,
        text=True,
        timeout=120
    )

    if result.returncode != 0:

        print(result.stdout)
        print(result.stderr)

        raise RuntimeError(
            "AIRFLOW_COMMAND_FAILED"
        )

    return result.stdout


def read_json(output):

    decoder = json.JSONDecoder()

    for index, character in enumerate(output):

        if character not in "[{":
            continue

        try:

            value, _ = decoder.raw_decode(
                output[index:]
            )

        except json.JSONDecodeError:

            continue

        if isinstance(value, (list, dict)):

            return value

    raise RuntimeError(
        "AIRFLOW_JSON_NOT_FOUND"
    )


def list_runs():

    output = airflow(
        "dags", "list-runs",
        DAG_ID,
        "-o", "json"
    )

    rows = read_json(output)

    assert isinstance(rows, list)

    return rows


def read_tasks(run_id):

    output = airflow(
        "tasks", "states-for-dag-run",
        DAG_ID,
        run_id,
        "-o", "json"
    )

    rows = read_json(output)

    assert isinstance(rows, list)

    return {
        row["task_id"]: row["state"]
        for row in rows
    }


def wait_for_run(run_id):

    started = time.monotonic()

    previous = {}

    while True:

        tasks = read_tasks(run_id)

        for task_id in EXPECTED_TASKS:

            state = tasks.get(task_id)

            if previous.get(task_id) != state:

                print(
                    "TASK:", task_id,
                    "| STATE:", state,
                    flush=True
                )

        previous = tasks

        runs = list_runs()

        matches = [
            row for row in runs
            if (
                row.get("run_id")
                or row.get("dag_run_id")
            ) == run_id
        ]

        assert len(matches) == 1

        state = matches[0]["state"]

        if state == "success":

            assert set(tasks) == set(
                EXPECTED_TASKS
            )

            assert all(
                value == "success"
                for value in tasks.values()
            )

            return (
                tasks,
                round(
                    time.monotonic() - started,
                    3
                )
            )

        if state == "failed":

            raise RuntimeError(
                "DAG_RUN_FAILED:"
                + json.dumps(tasks)
            )

        if (
            time.monotonic() - started
            >= TIMEOUT_SECONDS
        ):

            raise TimeoutError(
                "DAG_RUN_OBSERVATION_TIMEOUT"
            )

        time.sleep(POLL_SECONDS)


def trino(sql, parameters=None):

    return FEATURES.execute(
        sql,
        parameters or []
    )


def scalar(sql, parameters=None):

    rows = trino(sql, parameters)

    assert len(rows) == 1

    assert len(rows[0]) == 1

    return next(iter(rows[0].values()))


def vector_snapshot():

    points = base.scroll_points(
        with_vectors=True
    )

    return points


def compare_vectors(before, after):

    old_ids = set(before)

    new_ids = set(after)

    common = old_ids & new_ids

    vector_changes = 0

    payload_changes = 0

    preserved = 0

    for point_id in common:

        old = before[point_id]

        new = after[point_id]

        if old["vector"] != new["vector"]:

            vector_changes += 1

        else:

            preserved += 1

        if old["payload"] != new["payload"]:

            payload_changes += 1

    return {
        "inserted": len(new_ids - old_ids),
        "deleted": len(old_ids - new_ids),
        "vector_changes": vector_changes,
        "payload_changes": payload_changes,
        "preserved_vectors": preserved,
        "before_count": len(before),
        "after_count": len(after)
    }


def main():

    started = time.monotonic()

    # TC01: 현재 실행 중인 일일 배치 확인

    active = [
        row for row in list_runs()
        if row.get("state") in {
            "running", "queued"
        }
    ]

    assert not active, (
        "BATCH_DAG_ALREADY_ACTIVE",
        active
    )

    print("[PASS] TC01 No competing batch run")

    # TC02: 기존 Gold 및 Vector 기준 상태

    old_events = base.read_gold_events()

    before = vector_snapshot()

    old_run_ids = {
        row["gold_run_id"]
        for row in old_events
    }

    assert len(old_run_ids) == 1

    old_run_id = next(iter(old_run_ids))

    print("[PASS] TC02 Initial data snapshot")

    print("BEFORE_GOLD_RUN_ID:", old_run_id)

    print("BEFORE_GOLD_ROWS:", len(old_events))

    print("BEFORE_VECTOR_POINTS:", len(before))

    # TC03: 실제 Airflow DAG Run 생성

    now = datetime.now(timezone.utc)

    pipeline_run_id = (
        "manual__" + now.isoformat()
    )

    expected_run_id = now.strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    expected_date = now.astimezone(
        ZoneInfo("Asia/Seoul")
    ).date().isoformat()

    print("PIPELINE_RUN_ID:", pipeline_run_id)

    print("EXPECTED_GOLD_RUN_ID:", expected_run_id)

    print("EXPECTED_AS_OF_DATE:", expected_date)

    airflow(
        "dags", "trigger",
        DAG_ID,
        "--run-id", pipeline_run_id
    )

    print("[PASS] TC03 Manual DAG triggered")

    # TC04: 실제 DAG 및 8개 Task 실행 검증

    task_states, observed_seconds = (
        wait_for_run(pipeline_run_id)
    )

    print("[PASS] TC04 All eight DAG tasks")

    print(
        "DAG_OBSERVATION_SECONDS:",
        observed_seconds
    )

    # TC05: 새로운 Gold 배치 버전 검증

    events = base.read_gold_events()

    assert {
        row["gold_run_id"]
        for row in events
    } == {expected_run_id}

    assert {
        row["as_of_date"]
        for row in events
    } == {expected_date}

    assert expected_run_id != old_run_id

    print("[PASS] TC05 New Gold batch version")

    # TC06: Silver 및 Gold 행사 데이터 검증

    silver_count = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.silver.events
        """
    )

    gold_count = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.gold.event_recommendation
        """
    )

    assert silver_count > 0

    assert gold_count > 0

    assert silver_count >= gold_count

    assert gold_count == len(events)

    for table in (
        "cultureflow.silver.events",
        "cultureflow.gold.event_recommendation"
    ):

        duplicates = scalar(
            f"""
            SELECT
                COUNT(*)
                - COUNT(DISTINCT event_key)
            FROM {table}
            """
        )

        assert duplicates == 0, table

    print("[PASS] TC06 Silver Gold consistency")

    # TC07: Gold 통계 마트 기준 날짜 확인

    for table in (
        "region_statistics",
        "category_statistics",
        "price_statistics"
    ):

        count = scalar(
            f"""
            SELECT COUNT(*)
            FROM cultureflow.gold.{table}
            WHERE as_of_date = CAST(? AS DATE)
            """,
            [expected_date]
        )

        assert count > 0, table

        print(
            "STATISTICS_TABLE:", table,
            "| ROWS:", count
        )

    print("[PASS] TC07 Statistics availability")

    # TC08: Gold -> Qdrant 전체 데이터 정합성

    digest = base.validate_model()

    documents = base.build_documents(
        events,
        digest
    )

    vector_count = base.reconcile(
        documents
    )

    assert vector_count == gold_count

    print("[PASS] TC08 Full vector reconciliation")

    # TC09: Qdrant 배치 버전 대조

    after = vector_snapshot()

    assert len(after) == gold_count

    assert {
        point["payload"]["gold_run_id"]
        for point in after.values()
    } == {expected_run_id}

    assert {
        point["payload"]["as_of_date"]
        for point in after.values()
    } == {expected_date}

    print("[PASS] TC09 Vector batch version")

    # TC10: 증분 변경 결과 측정

    changes = compare_vectors(
        before,
        after
    )

    assert (
        changes["before_count"]
        + changes["inserted"]
        - changes["deleted"]
        == changes["after_count"]
    )

    unchanged_embedding_count = 0

    for point_id in set(before) & set(after):

        old = before[point_id]

        new = after[point_id]

        if (
            old["payload"].get("embedding_hash")
            == new["payload"].get("embedding_hash")
        ):

            assert old["vector"] == new["vector"]

            unchanged_embedding_count += 1

    print("[PASS] TC10 Incremental vector preservation")

    print(
        "VECTOR_CHANGES:",
        json.dumps(changes)
    )

    print(
        "UNCHANGED_EMBEDDINGS_PRESERVED:",
        unchanged_embedding_count
    )

    # TC11: 테스트 중 Gold 원천 안정성 확인

    current = base.read_gold_events()

    assert (
        sync.source_fingerprint(events)
        == sync.source_fingerprint(current)
    )

    print("[PASS] TC11 Gold source stability")

    # TC12: 실제 Hybrid Search 동작 확인

    from hybrid_retriever import HybridRetriever

    result = HybridRetriever().search(
        "서울에서 볼 수 있는 전시",
        top_k=3,
        allow_fallback=False
    )

    assert result["retrieval_mode"] == "HYBRID"

    assert result["results"]

    assert all(
        row["gold_run_id"] == expected_run_id
        for row in result["results"]
    )

    print("[PASS] TC12 Post-sync hybrid search")

    print(
        "SEARCH_RESULTS:",
        len(result["results"])
    )

    summary = {
        "task": "TASK-047-06",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "pipeline_run_id": pipeline_run_id,
        "gold_run_id": expected_run_id,
        "as_of_date": expected_date,
        "task_states": task_states,
        "silver_rows": silver_count,
        "gold_rows": gold_count,
        "qdrant_points": vector_count,
        "vector_changes": changes,
        "unchanged_embeddings_preserved":
            unchanged_embedding_count,
        "dag_observation_seconds":
            observed_seconds,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    path = (
        REPORT_DIR
        / "vector_dag_e2e_report.json"
    )

    path.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    print("\n===== VECTOR DAG E2E SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")

    print("DAG_TASKS: 8")
    print("SUCCESSFUL_TASKS: 8")

    print("SILVER_ROWS:", silver_count)
    print("GOLD_ROWS:", gold_count)
    print("QDRANT_POINTS:", vector_count)

    print("GOLD_VERSION: PASS")
    print("VECTOR_VERSION: PASS")
    print("INCREMENTAL_PRESERVATION: PASS")
    print("HYBRID_SEARCH: PASS")

    print(
        "TOTAL_DURATION_SECONDS:",
        summary["duration_seconds"]
    )

    print("REPORT:", path)

    print("[SUCCESS] Vector DAG E2E")


if __name__ == "__main__":

    main()
