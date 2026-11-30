import subprocess
import time
import json

from datetime import datetime, timezone

from test_mysql_silver_reconciliation import (
    load_mysql,
    load_silver,
    build_index
)

from test_gold_cdc_reconciliation import (
    test_event_dimension,
    test_event_metrics,
    test_user_preferences,
    test_daily_activity
)


DAG_ID = "cultureflow_cdc_pipeline"

EXPECTED_TASKS = {
    "initialize_cdc",
    "kafka_to_bronze",
    "bronze_to_silver_cdc",
    "silver_cdc_current_state",
    "build_event_engagement",
    "build_user_preferences",
    "build_daily_user_activity",
    "validate_execution"
}


def execute(command, **kwargs):

    return subprocess.run(
        command,
        check=True,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=120,
        **kwargs
    ).stdout.strip()


def get_scheduler():

    output = execute([
        "docker", "ps",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--filter",
        "label=com.docker.compose.service=airflow-scheduler",
        "--format", "{{.Names}}"
    ])

    names = output.splitlines()

    assert len(names) == 1, names

    return names[0]


def airflow_cli(scheduler, *args):

    return execute([
        "docker", "exec",
        scheduler,
        "airflow",
        *args
    ])


def query_metadata(scheduler, run_id):

    code = """
import json
import sys

from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.utils.session import create_session

dag_id = sys.argv[1]
run_id = sys.argv[2]

with create_session() as session:

    dag = session.query(DagModel).filter(
        DagModel.dag_id == dag_id
    ).one()

    runs = session.query(DagRun).filter(
        DagRun.dag_id == dag_id,
        DagRun.state.in_(["running", "queued"])
    ).all()

    run = session.query(DagRun).filter(
        DagRun.dag_id == dag_id,
        DagRun.run_id == run_id
    ).one_or_none()

    tasks = []

    if run is not None:

        instances = session.query(TaskInstance).filter(
            TaskInstance.dag_id == dag_id,
            TaskInstance.run_id == run_id
        ).all()

        tasks = [
            {
                "task_id": row.task_id,
                "state": row.state,
                "duration": row.duration
            }
            for row in instances
        ]

    result = {
        "paused": dag.is_paused,
        "active_runs": [
            row.run_id for row in runs
        ],
        "run_state": (
            run.state if run is not None else None
        ),
        "run_duration": (
            (run.end_date - run.start_date).total_seconds()
            if run is not None
            and run.start_date is not None
            and run.end_date is not None
            else None
        ),
        "tasks": tasks
    }

print("RESULT_JSON:" + json.dumps(result))
"""

    output = execute([
        "docker", "exec",
        scheduler,
        "python", "-c",
        code,
        DAG_ID,
        run_id
    ])

    lines = [
        line for line in output.splitlines()
        if line.startswith("RESULT_JSON:")
    ]

    assert len(lines) == 1

    return json.loads(
        lines[0].split(":", 1)[1]
    )


def validate_data():

    mysql = build_index(load_mysql())
    silver = build_index(load_silver())

    for table in (
        "users",
        "favorites",
        "user_events"
    ):

        assert mysql[table] == silver[table], table

        print(
            "TABLE:", table,
            "| ACTIVE_ROWS:", len(mysql[table]),
            "| MISMATCH: 0"
        )

    print("[PASS] MySQL Silver consistency")

    test_event_dimension()
    test_event_metrics()
    test_user_preferences()
    test_daily_activity()

    print("[PASS] Gold data reconciliation")


def main():

    scheduler = get_scheduler()

    run_id = (
        "manual__"
        + datetime.now(timezone.utc).isoformat()
    )

    print("SCHEDULER:", scheduler)
    print("DAG_ID:", DAG_ID)
    print("RUN_ID:", run_id)

    initial = query_metadata(
        scheduler,
        run_id
    )

    assert initial["paused"] is True
    assert not initial["active_runs"]

    print("[PASS] CDC preflight")

    completed = None
    concurrent_runs = set()

    try:

        airflow_cli(
            scheduler,
            "dags", "trigger",
            DAG_ID,
            "--run-id", run_id
        )

        print("[PASS] Manual DAG Run created")

        airflow_cli(
            scheduler,
            "dags", "unpause",
            DAG_ID
        )

        print("[PASS] CDC scheduler enabled")

        deadline = time.monotonic() + 1200

        previous_states = {}

        while time.monotonic() < deadline:

            state = query_metadata(
                scheduler,
                run_id
            )

            concurrent_runs.update(
                value
                for value in state["active_runs"]
                if value != run_id
            )

            for task in sorted(
                state["tasks"],
                key=lambda row: row["task_id"]
            ):

                task_id = task["task_id"]
                task_state = task["state"]

                if previous_states.get(
                    task_id
                ) != task_state:

                    print(
                        "TASK:", task_id,
                        "| STATE:", task_state
                    )

                    previous_states[
                        task_id
                    ] = task_state

            if state["run_state"] == "success":

                completed = state
                break

            if state["run_state"] == "failed":

                raise RuntimeError(
                    "CDC_DAG_RUN_FAILED"
                )

            time.sleep(5)

        assert completed is not None, (
            "CDC_DAG_RUN_TIMEOUT"
        )

        actual_tasks = {
            row["task_id"]: row["state"]
            for row in completed["tasks"]
        }

        assert set(actual_tasks) == EXPECTED_TASKS

        assert all(
            state == "success"
            for state in actual_tasks.values()
        )

        print("[PASS] All eight Airflow tasks")

    finally:

        airflow_cli(
            scheduler,
            "dags", "pause",
            DAG_ID
        )

        final_state = query_metadata(
            scheduler,
            run_id
        )

        assert final_state["paused"] is True

        print("[PASS] CDC paused after test")

        print(
            "REMAINING_ACTIVE_RUNS:",
            final_state["active_runs"]
        )

    assert not final_state["active_runs"], (
        "ACTIVE_CDC_RUNS_REMAIN"
    )

    print(
        "OTHER_OBSERVED_RUNS:",
        sorted(concurrent_runs)
    )

    validate_data()

    print("\n===== AIRFLOW CDC SUMMARY =====")

    print("DAG_RUN_STATE: SUCCESS")
    print("SUCCESSFUL_TASKS: 8")
    print("EXPECTED_TASKS: 8")

    print(
        "DAG_DURATION_SECONDS:",
        completed["run_duration"]
    )

    for task in sorted(
        completed["tasks"],
        key=lambda row: row["task_id"]
    ):

        print(
            "TASK_DURATION:",
            task["task_id"],
            task["duration"]
        )

    print("MYSQL_SILVER_MISMATCHES: 0")
    print("GOLD_MARTS_VALIDATED: 3")
    print("CDC_SCHEDULE: PAUSED")

    print("[SUCCESS] Airflow CDC manual execution")


if __name__ == "__main__":
    main()
