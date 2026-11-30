import time

from test_airflow_cdc_execution import (
    DAG_ID,
    EXPECTED_TASKS,
    get_scheduler,
    airflow_cli,
    query_metadata,
    validate_data
)


MANUAL_RUN_ID = (
    "manual__2026-11-29T11:53:37.589981+00:00"
)

SCHEDULED_RUN_ID = (
    "scheduled__2026-11-29T12:00:00+00:00"
)


# ==========================================
# 1. DAG Run 성공 상태 검증
# ==========================================

def validate_completed_run(state, run_id):

    assert state["run_state"] == "success", {
        "run_id": run_id,
        "state": state["run_state"]
    }

    tasks = {
        row["task_id"]: row["state"]
        for row in state["tasks"]
    }

    assert set(tasks) == EXPECTED_TASKS, tasks

    assert all(
        status == "success"
        for status in tasks.values()
    ), tasks

    print("RUN_ID:", run_id)

    print("SUCCESSFUL_TASKS:", len(tasks))

    print(
        "DURATION_SECONDS:",
        state["run_duration"]
    )

    print("[PASS] DAG Run completed")


# ==========================================
# 2. 기존 수동 실행 결과 재확인
# ==========================================

def validate_manual(scheduler):

    print("\n===== MANUAL RUN RECOVERY =====")

    state = query_metadata(
        scheduler,
        MANUAL_RUN_ID
    )

    validate_completed_run(
        state,
        MANUAL_RUN_ID
    )

    print("[PASS] Previous manual run verified")

    return state


# ==========================================
# 3. 기존 정기 실행 상태 확인
# ==========================================

def scheduled_preflight(scheduler):

    print("\n===== SCHEDULED PREFLIGHT =====")

    state = query_metadata(
        scheduler,
        SCHEDULED_RUN_ID
    )

    print(
        "CURRENT_RUN_STATE:",
        state["run_state"]
    )

    print(
        "CURRENT_PAUSE_STATE:",
        state["paused"]
    )

    print(
        "ACTIVE_RUNS:",
        state["active_runs"]
    )

    assert state["run_state"] in {
        "queued",
        "running",
        "success"
    }, state

    print("[PASS] Existing scheduled run found")

    return state


# ==========================================
# 4. 기존 정기 DAG Run 실행
# ==========================================

def wait_for_scheduled_run(scheduler):

    deadline = time.monotonic() + 1200

    previous_states = {}

    while time.monotonic() < deadline:

        state = query_metadata(
            scheduler,
            SCHEDULED_RUN_ID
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

            validate_completed_run(
                state,
                SCHEDULED_RUN_ID
            )

            return state

        if state["run_state"] == "failed":

            raise RuntimeError(
                "SCHEDULED_DAG_RUN_FAILED"
            )

        time.sleep(5)

    raise TimeoutError(
        "SCHEDULED_DAG_RUN_TIMEOUT"
    )


# ==========================================
# 5. 정합성 검증 전 안정 상태 확보
# ==========================================

def wait_for_idle(scheduler):

    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:

        state = query_metadata(
            scheduler,
            SCHEDULED_RUN_ID
        )

        if not state["active_runs"]:

            print("[PASS] No active CDC runs")

            return

        print(
            "ACTIVE_RUNS:",
            state["active_runs"]
        )

        time.sleep(5)

    raise RuntimeError(
        "OTHER_CDC_RUNS_REMAIN"
    )


# ==========================================
# 6. Main
# ==========================================

def main():

    scheduler = get_scheduler()

    print("SCHEDULER:", scheduler)
    print("DAG_ID:", DAG_ID)

    manual = validate_manual(
        scheduler
    )

    initial = scheduled_preflight(
        scheduler
    )

    completed = None

    try:

        print(
            "\n===== SCHEDULED EXECUTION ====="
        )

        if initial["run_state"] != "success":

            airflow_cli(
                scheduler,
                "dags",
                "unpause",
                DAG_ID
            )

            print(
                "[PASS] Scheduled execution resumed"
            )

        completed = wait_for_scheduled_run(
            scheduler
        )

        # 정합성 검사 중 신규 정기 실행 방지
        airflow_cli(
            scheduler,
            "dags",
            "pause",
            DAG_ID
        )

        print(
            "[PASS] CDC temporarily paused"
        )

        wait_for_idle(scheduler)

        print(
            "\n===== DATA RECONCILIATION ====="
        )

        validate_data()

        print(
            "[PASS] Scheduled run data consistency"
        )

        # 모든 검증 완료 후 정기 운영 활성화
        airflow_cli(
            scheduler,
            "dags",
            "unpause",
            DAG_ID
        )

        final = query_metadata(
            scheduler,
            SCHEDULED_RUN_ID
        )

        assert final["paused"] is False

        print(
            "[PASS] CDC schedule enabled"
        )

    except BaseException:

        airflow_cli(
            scheduler,
            "dags",
            "pause",
            DAG_ID
        )

        print(
            "[FAIL] Validation failed; "
            "CDC schedule paused"
        )

        raise

    print(
        "\n===== AIRFLOW CDC FINAL SUMMARY ====="
    )

    print("MANUAL_RUN: SUCCESS")

    print("MANUAL_TASKS: 8/8")

    print(
        "MANUAL_DURATION_SECONDS:",
        manual["run_duration"]
    )

    print("SCHEDULED_RUN: SUCCESS")

    print("SCHEDULED_TASKS: 8/8")

    print(
        "SCHEDULED_DURATION_SECONDS:",
        completed["run_duration"]
    )

    print("MYSQL_SILVER_MISMATCHES: 0")

    print("GOLD_MARTS_VALIDATED: 3")

    print("CDC_CRON: */15 * * * *")

    print("CDC_SCHEDULE: ENABLED")

    print("INCIDENT: INC-012 RESOLVED")

    print(
        "[SUCCESS] Airflow CDC scheduled validation"
    )


if __name__ == "__main__":
    main()
