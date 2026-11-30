import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[2]

REPORT_DIR = ROOT / "docs/profiling"

SCHEDULER = "cultureflow-airflow-scheduler"

CATALOG = "cultureflow-iceberg-rest"

DAGS = [
    "cultureflow_bronze_silver",
    "cultureflow_cdc_pipeline"
]

RUNNERS = [
    "spark-runner",
    "ingestion-runner",
    "vector-runner"
]

STATE_PATH = (
    ROOT
    / "data/backups/catalog/maintenance_state.json"
)

REPORT_PATH = (
    REPORT_DIR
    / "catalog_migration_ready_report.json"
)

TIMEOUT_SECONDS = 1800

POLL_SECONDS = 15


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:
        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:5])
        )

    return result.stdout.strip()


def airflow(*args):

    return run(
        "docker", "exec",
        SCHEDULER,
        "airflow",
        *args
    )


def read_json(output):

    decoder = json.JSONDecoder()

    for index, char in enumerate(output):

        if char not in "[{":
            continue

        try:
            value, _ = decoder.raw_decode(
                output[index:]
            )
        except json.JSONDecodeError:
            continue

        if isinstance(value, (dict, list)):
            return value

    raise RuntimeError(
        "JSON_OUTPUT_NOT_FOUND"
    )


def normalize_boolean(value):

    if type(value) is bool:
        return value

    if isinstance(value, str):

        normalized = value.strip().lower()

        if normalized == "true":
            return True

        if normalized == "false":
            return False

    raise ValueError(
        "INVALID_DAG_PAUSE_STATE"
    )


def get_pause_states():

    rows = read_json(
        airflow(
            "dags", "list",
            "-o", "json"
        )
    )

    states = {}

    for dag_id in DAGS:

        matches = [
            row for row in rows
            if row.get("dag_id") == dag_id
        ]

        assert len(matches) == 1, dag_id

        states[dag_id] = normalize_boolean(
            matches[0]["is_paused"]
        )

    return states


def get_active_runs():

    active = {}

    for dag_id in DAGS:

        rows = read_json(
            airflow(
                "dags", "list-runs",
                dag_id,
                "-o", "json"
            )
        )

        active[dag_id] = [
            {
                "run_id": (
                    row.get("run_id")
                    or row.get("dag_run_id")
                ),
                "state": row.get("state")
            }

            for row in rows

            if row.get("state") in {
                "running", "queued"
            }
        ]

    return active


def get_runner_states():

    states = {}

    for runner in RUNNERS:

        code = (
            "import json, urllib.request;"
            "r=urllib.request.urlopen("
            f"'http://{runner}:8088/health',"
            "timeout=10);"
            "print(json.dumps(json.load(r)))"
        )

        data = json.loads(
            run(
                "docker", "exec",
                SCHEDULER,
                "python", "-c", code
            )
        )

        assert data["status"] == "healthy"

        assert type(
            data.get("busy")
        ) is bool

        states[runner] = {
            "status": data["status"],
            "busy": data["busy"]
        }

    return states


def inspect_catalog():

    return json.loads(
        run(
            "docker", "inspect",
            CATALOG
        )
    )[0]


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def save_json(path, value):

    temporary = path.with_suffix(
        path.suffix + ".tmp"
    )

    temporary.write_text(
        json.dumps(
            value,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def wait_until_idle():

    started = time.monotonic()

    stable_checks = 0

    while True:

        active = get_active_runs()

        runners = get_runner_states()

        active_count = sum(
            len(rows)
            for rows in active.values()
        )

        busy_count = sum(
            row["busy"]
            for row in runners.values()
        )

        print(
            "ACTIVE_DAG_RUNS:", active_count,
            "| BUSY_RUNNERS:", busy_count,
            flush=True
        )

        if active_count == 0 and busy_count == 0:

            stable_checks += 1

        else:

            stable_checks = 0

        if stable_checks >= 2:

            return {
                "active_runs": active,
                "runners": runners
            }

        if (
            time.monotonic() - started
            >= TIMEOUT_SECONDS
        ):
            raise TimeoutError(
                "MAINTENANCE_DRAIN_TIMEOUT"
            )

        time.sleep(POLL_SECONDS)


def execute_test(filename, log_name, marker):

    log_path = REPORT_DIR / log_name

    with log_path.open(
        "w",
        encoding="utf-8"
    ) as log:

        result = subprocess.run(
            [
                sys.executable,
                "-u",
                str(ROOT / "tests" / filename)
            ],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=600
        )

    output = log_path.read_text(
        encoding="utf-8",
        errors="replace"
    )

    if result.returncode != 0:

        print("\n".join(
            output.splitlines()[-40:]
        ))

        raise RuntimeError(
            f"VALIDATION_FAILED: {filename}"
        )

    assert marker in output.splitlines()

    print("\n".join(
        output.splitlines()[-18:]
    ))


def load_report(filename):

    data = json.loads(
        (REPORT_DIR / filename).read_text(
            encoding="utf-8"
        )
    )

    assert data["status"] == "PASS"

    return data


def restore_pause_states(states):

    for dag_id, paused in states.items():

        command = (
            "pause" if paused else "unpause"
        )

        airflow(
            "dags", command, dag_id
        )

    assert get_pause_states() == states

    print("[PASS] Original DAG states restored")


def main():

    started = time.monotonic()

    print("===== CATALOG MAINTENANCE PREPARATION =====")

    # TC01: 기존 마이그레이션 사전 점검 증적

    preflight = load_report(
        "catalog_migration_preflight_report.json"
    )

    before = inspect_catalog()

    assert before["State"]["Running"]

    assert before["Id"] == (
        preflight["catalog_container_id"]
    ), "CATALOG_CONTAINER_CHANGED"

    print("[PASS] TC01 Migration preflight evidence")

    # TC02: 중복 유지보수 진입 방지

    if STATE_PATH.exists():

        existing = json.loads(
            STATE_PATH.read_text(
                encoding="utf-8"
            )
        )

        if existing.get("status") in {
            "PREPARING",
            "READY",
            "RECOVERY_REQUIRED"
        }:
            raise RuntimeError(
                "EXISTING_MAINTENANCE_SESSION"
            )

    original_states = get_pause_states()

    print(
        "ORIGINAL_DAG_STATES:",
        json.dumps(original_states)
    )

    print("[PASS] TC02 Original DAG states recorded")

    state = {
        "status": "PREPARING",
        "original_dag_pause_states":
            original_states,
        "catalog_container_id": before["Id"],
        "catalog_started_at":
            before["State"]["StartedAt"],
        "started_at": timestamp()
    }

    save_json(STATE_PATH, state)

    completed = False

    try:

        # TC03: 대상 DAG 일시 중지

        for dag_id in DAGS:

            airflow(
                "dags", "pause", dag_id
            )

        assert all(
            get_pause_states().values()
        )

        print("[PASS] TC03 Batch and CDC DAGs paused")

        # TC04: 기존 실행 작업 종료 대기

        idle = wait_until_idle()

        assert all(
            not rows
            for rows in
            idle["active_runs"].values()
        )

        print("[PASS] TC04 Active DAG runs drained")

        # TC05: Runner 실행 종료 확인

        assert all(
            row["busy"] is False
            for row in idle["runners"].values()
        )

        print("[PASS] TC05 All runners idle")

        # TC06: 최신 SQLite 백업 생성

        execute_test(
            "test_catalog_jdbc_backup.py",
            "catalog_migration_fresh_backup.txt",
            "[SUCCESS] TASK-050-03-01"
        )

        backup = load_report(
            "catalog_backup_report.json"
        )

        backup_path = (
            ROOT / backup["backup_path"]
        )

        assert backup_path.is_file()

        digest = hashlib.sha256(
            backup_path.read_bytes()
        ).hexdigest()

        assert digest == (
            backup["backup_sha256"]
        )

        assert datetime.fromisoformat(
            backup["checked_at"]
        ) >= datetime.fromisoformat(
            state["started_at"]
        )

        print("[PASS] TC06 Fresh verified backup")

        # TC07: 최신 백업 복구 및 영속성 검증

        execute_test(
            "test_catalog_restore.py",
            "catalog_migration_fresh_restore.txt",
            "[SUCCESS] TASK-050-03-02"
        )

        restore = load_report(
            "catalog_restore_report.json"
        )

        assert restore["backup_sha256"] == digest

        assert restore["restore_verified"] is True

        assert restore[
            "test_volume_persistence_verified"
        ] is True

        print("[PASS] TC07 Fresh backup restore verified")

        # TC08: 백업 이후 작업 상태 재검증

        assert all(
            get_pause_states().values()
        )

        idle = wait_until_idle()

        assert all(
            not rows
            for rows in
            idle["active_runs"].values()
        )

        assert all(
            row["busy"] is False
            for row in idle["runners"].values()
        )

        print("[PASS] TC08 Maintenance state stable")

        # TC09: 최신 Catalog Manifest 일치 확인

        sys.path.insert(
            0,
            str(ROOT / "tests")
        )

        from test_catalog_backup import catalog_manifest

        expected = json.loads(
            (ROOT / backup["manifest_path"]).read_text(
                encoding="utf-8"
            )
        )

        assert catalog_manifest() == expected, (
            "CATALOG_CHANGED_AFTER_BACKUP"
        )

        assert hashlib.sha256(
            backup_path.read_bytes()
        ).hexdigest() == digest

        print("[PASS] TC09 Latest catalog manifest verified")

        # TC10: 기존 Catalog 유지 확인

        after = inspect_catalog()

        assert before["Id"] == after["Id"]

        assert (
            before["State"]["StartedAt"]
            == after["State"]["StartedAt"]
        )

        assert after["State"]["Running"]

        print("[PASS] TC10 Production catalog preserved")

        state.update({
            "status": "READY",
            "backup_path": backup["backup_path"],
            "backup_sha256": digest,
            "manifest_path": backup["manifest_path"],
            "ready_at": timestamp()
        })

        report = {
            "task": "TASK-050-03-03-B",
            "status": "PASS",
            "test_cases": 10,
            "passed": 10,
            "failed": 0,
            "maintenance_mode": True,
            "original_dag_pause_states":
                original_states,
            "current_dag_pause_states":
                get_pause_states(),
            "active_dag_runs": 0,
            "busy_runners": 0,
            "backup_path": backup["backup_path"],
            "backup_sha256": digest,
            "backup_bytes": backup["backup_bytes"],
            "manifest_path": backup["manifest_path"],
            "registered_tables":
                restore["table_count"],
            "namespaces":
                restore["namespace_count"],
            "restore_verified": True,
            "catalog_container_id": after["Id"],
            "catalog_restarted": False,
            "catalog_recreated": False,
            "migration_performed": False,
            "duration_seconds": round(
                time.monotonic() - started,
                3
            ),
            "checked_at": timestamp()
        }

        save_json(REPORT_PATH, report)

        save_json(STATE_PATH, state)

        completed = True

        print("\n===== MAINTENANCE PREPARATION SUMMARY =====")
        print("TEST_CASES: 10")
        print("PASSED: 10")
        print("FAILED: 0")
        print("MAINTENANCE_MODE: ACTIVE")
        print("BATCH_DAG_PAUSED: True")
        print("CDC_DAG_PAUSED: True")
        print("ACTIVE_DAG_RUNS: 0")
        print("BUSY_RUNNERS: 0")
        print("FRESH_BACKUP: PASS")
        print("FRESH_RESTORE: PASS")
        print("REGISTERED_TABLES:", restore["table_count"])
        print("NAMESPACES:", restore["namespace_count"])
        print("CATALOG_RESTARTED: 0")
        print("MIGRATION_PERFORMED: False")
        print("BACKUP:", backup_path)
        print("REPORT:", REPORT_PATH)
        print("MAINTENANCE_STATE:", STATE_PATH)
        print("[SUCCESS] TASK-050-03-03-B")

    finally:

        if not completed:

            print("[WARNING] Preparation failed")

            try:

                restore_pause_states(
                    original_states
                )

                state["status"] = "ABORTED"

            except Exception:

                state["status"] = (
                    "RECOVERY_REQUIRED"
                )

                print(
                    "[WARNING] Manual DAG state "
                    "recovery required"
                )

            state["updated_at"] = timestamp()

            save_json(STATE_PATH, state)


if __name__ == "__main__":
    main()
