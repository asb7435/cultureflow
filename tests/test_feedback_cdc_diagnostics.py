import json
import re
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "docs/profiling"

REPORT = REPORT_DIR / "feedback_cdc_diagnostics_report.json"

AIRFLOW = "cultureflow-airflow-api-server"
DAG_ID = "cultureflow_cdc_pipeline"

CONTAINER = "cultureflow-culturelink"

SOURCE_REPORT = (
    REPORT_DIR / "container_feedback_e2e_report.json"
)

SECRET_PATTERN = re.compile(
    r"(?i)((?:password|passwd|secret|token|"
    r"api[_-]?key|authorization|"
    r"access[_-]?key)\s*[:=]\s*)"
    r"([^\s,;]+)"
)


def redact(text):

    text = SECRET_PATTERN.sub(
        r"\1[REDACTED]", text
    )

    env = ROOT / ".env"

    if env.exists():

        for line in env.read_text(
            encoding="utf-8"
        ).splitlines():

            if "=" not in line:
                continue

            key, value = line.split("=", 1)

            if not re.search(
                r"PASSWORD|SECRET|TOKEN|KEY",
                key,
                re.IGNORECASE
            ):
                continue

            value = value.strip().strip("\"'")

            if len(value) >= 4:

                text = text.replace(
                    value, "[REDACTED]"
                )

    token_file = (
        ROOT / "airflow/secrets/runner_token"
    )

    if token_file.exists():

        token = token_file.read_text().strip()

        if len(token) >= 4:

            text = text.replace(
                token, "[REDACTED]"
            )

    return text


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    return {
        "returncode": result.returncode,
        "stdout": redact(result.stdout),
        "stderr": redact(result.stderr)
    }


def airflow(*args):

    return run(
        "docker", "exec",
        AIRFLOW,
        "airflow",
        *args
    )


def parse_json(result):

    assert result["returncode"] == 0

    return json.loads(result["stdout"])


def normalize_state(value):

    return str(value or "").lower()


def task_states(run_id):

    output = airflow(
        "tasks",
        "states-for-dag-run",
        DAG_ID,
        run_id,
        "-o", "json"
    )

    return parse_json(output)


def task_log_files(run_id, task_id):

    code = r'''
import sys
import json
from pathlib import Path

run_id, task_id = sys.argv[1:3]

root = Path("/opt/airflow/logs")

directory = (
    root
    / "dag_id=cultureflow_cdc_pipeline"
    / ("run_id=" + run_id)
    / ("task_id=" + task_id)
)

files = sorted(directory.rglob("*.log"))

result = []

for path in files:

    text = path.read_text(
        encoding="utf-8",
        errors="replace"
    )

    result.append({
        "file": str(path.relative_to(root)),
        "tail": text.splitlines()[-100:]
    })

print(json.dumps(result))
'''

    result = run(
        "docker", "exec",
        AIRFLOW,
        "python", "-c", code,
        run_id, task_id
    )

    if result["returncode"] != 0:

        return {
            "status": "UNAVAILABLE",
            "files": []
        }

    return {
        "status": "OK",
        "files": json.loads(
            result["stdout"]
        )
    }


def inspect_runner():

    code = r'''
import json
import urllib.request

urls = {
    "spark_runner":
        "http://spark-runner:8088/health",
    "vector_runner":
        "http://vector-runner:8088/health"
}

results = {}

for name, url in urls.items():

    try:

        with urllib.request.urlopen(
            url, timeout=5
        ) as response:

            data = json.loads(
                response.read()
            )

            results[name] = {
                "status": response.status,
                "payload": data
            }

    except Exception as error:

        results[name] = {
            "status": "UNAVAILABLE",
            "error_type": type(error).__name__
        }

print(json.dumps(results))
'''

    result = run(
        "docker", "exec",
        AIRFLOW,
        "python", "-c", code
    )

    return parse_json(result)


def runner_logs():

    output = run(
        "docker", "logs",
        "--since", "30m",
        "--tail", "150",
        "cultureflow-spark-runner"
    )

    return output


def verify_user_state(user_id):

    code = r'''
import sys
import json

from feature_repository import FeatureRepository
from mysql_client import get_connection

uid = int(sys.argv[1])

assert uid > 0

repository = FeatureRepository()

result = {
    "mysql": {},
    "silver": {},
    "gold": {}
}

connection = get_connection()

try:

    with connection.cursor() as cursor:

        for table in (
            "users",
            "auth_accounts",
            "favorites",
            "user_events"
        ):

            cursor.execute(
                f"SELECT COUNT(*) AS n "
                f"FROM `{table}` "
                "WHERE user_id = %s",
                (uid,)
            )

            result["mysql"][table] = int(
                cursor.fetchone()["n"]
            )

finally:

    connection.close()

for table in (
    "app_users",
    "app_favorites",
    "app_user_events"
):

    rows = repository.execute(
        f"""
        SELECT
            is_deleted,
            COUNT(*) AS row_count
        FROM cultureflow.silver.{table}
        WHERE user_id = ?
        GROUP BY is_deleted
        """,
        [uid]
    )

    result["silver"][table] = {
        "active": sum(
            int(row["row_count"])
            for row in rows
            if not row["is_deleted"]
        ),
        "deleted": sum(
            int(row["row_count"])
            for row in rows
            if row["is_deleted"]
        )
    }

rows = repository.execute(
    """
    SELECT COUNT(*) AS row_count
    FROM cultureflow.gold.user_preferences
    WHERE user_id = ?
    """,
    [uid]
)

result["gold"]["user_preferences"] = int(
    rows[0]["row_count"]
)

print(json.dumps(result))
'''

    result = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code,
        str(user_id)
    )

    return parse_json(result)


def inspect_containers():

    names = [
        "cultureflow-spark-runner",
        "cultureflow-spark",
        "cultureflow-kafka",
        "cultureflow-debezium",
        "cultureflow-iceberg-rest",
        "cultureflow-minio",
        "cultureflow-airflow-scheduler"
    ]

    output = {}

    for name in names:

        result = run(
            "docker", "inspect",
            "--format",
            "{{json .State}}",
            name
        )

        if result["returncode"] != 0:

            output[name] = {
                "status": "UNAVAILABLE"
            }

            continue

        state = json.loads(result["stdout"])

        output[name] = {
            "running": state.get("Running"),
            "status": state.get("Status"),
            "oom_killed": state.get("OOMKilled"),
            "exit_code": state.get("ExitCode"),
            "health": state.get(
                "Health", {}
            ).get("Status", "not_configured")
        }

    return output


def source_inventory():

    path = (
        ROOT / "airflow/dags"
        / "cultureflow_cdc_pipeline.py"
    )

    return redact(
        path.read_text(encoding="utf-8")
    )


def main():

    print("===== FEEDBACK CDC DIAGNOSTICS =====")

    previous = json.loads(
        SOURCE_REPORT.read_text(
            encoding="utf-8"
        )
    )

    assert previous["status"] == "REVIEW_REQUIRED"

    identity = previous["test_identity"]

    user_id = int(identity["user_id"])

    token = identity["email"].split(
        "culturelink-feedback-", 1
    )[1].split("@", 1)[0]

    assert re.fullmatch(
        r"[a-f0-9]{32}", token
    )

    run_ids = {
        phase: (
            "manual__feedback_"
            + token + "_" + phase
        )
        for phase in ("apply", "cleanup")
    }

    report = {
        "task": "TASK-052-06-E-01",
        "status": "DIAGNOSTICS_ONLY",
        "test_user_id": user_id,
        "run_ids": run_ids,
        "dag_runs": {},
        "diagnostic_errors": {},
        "database_modified": False,
        "dag_triggered": False,
        "image_rebuilt": False,
        "containers_restarted": 0,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    print("[PASS] Previous failure evidence")
    print("TEST_USER_ID:", user_id)

    print("\n===== FAILED DAG TASKS =====")

    for phase, run_id in run_ids.items():

        print("PHASE:", phase)
        print("RUN_ID:", run_id)

        rows = task_states(run_id)

        failures = []

        for row in rows:

            task_id = row.get("task_id")
            state = normalize_state(
                row.get("state")
            )

            print(
                "TASK:", task_id,
                "| STATE:", state
            )

            if state == "failed":

                logs = task_log_files(
                    run_id, task_id
                )

                failures.append({
                    "task_id": task_id,
                    "logs": logs
                })

                print(
                    "\n----- FAILED TASK LOG:",
                    task_id, "-----"
                )

                if not logs["files"]:

                    print("TASK_LOG_NOT_FOUND")

                for item in logs["files"]:

                    print("LOG_FILE:", item["file"])

                    for line in item["tail"]:

                        print(line)

        report["dag_runs"][phase] = {
            "task_states": rows,
            "failed_tasks": failures
        }

    print("\n===== RECENT CDC RUNS =====")

    runs = parse_json(
        airflow(
            "dags", "list-runs",
            DAG_ID, "-o", "json"
        )
    )

    def order_key(row):

        return str(
            row.get("start_date")
            or row.get("logical_date")
            or ""
        )

    recent = sorted(
        runs,
        key=order_key,
        reverse=True
    )[:10]

    report["recent_runs"] = recent

    for row in recent:

        print(
            "RUN:",
            row.get("run_id")
            or row.get("dag_run_id"),
            "| STATE:", row.get("state")
        )

    checks = [
        ("runner_health", inspect_runner),
        ("spark_runner_logs", runner_logs),
        ("container_states", inspect_containers),
        ("user_state", lambda: verify_user_state(user_id)),
        ("dag_source", source_inventory)
    ]

    for name, function in checks:

        print(
            "\n=====",
            name.upper(),
            "====="
        )

        try:

            result = function()

            report[name] = result

            if isinstance(result, str):

                print(result)

            elif name == "spark_runner_logs":

                print(result["stdout"])
                print(result["stderr"])

            else:

                print(
                    json.dumps(
                        result,
                        ensure_ascii=False,
                        indent=2
                    )
                )

        except Exception as error:

            report["diagnostic_errors"][name] = (
                type(error).__name__
            )

            print(
                "[REVIEW_REQUIRED]",
                type(error).__name__
            )

    print("\n===== CDC DIAGNOSTICS SUMMARY =====")

    for phase, data in report["dag_runs"].items():

        failed_names = [
            item["task_id"]
            for item in data["failed_tasks"]
        ]

        print(
            phase.upper() + "_FAILED_TASKS:",
            failed_names
        )

    print(
        "DIAGNOSTIC_ERRORS:",
        report["diagnostic_errors"]
    )

    print("DAG_TRIGGERED: False")
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("DEFECT_RESOLVED: False")

    REPORT.write_text(
        redact(
            json.dumps(
                report,
                ensure_ascii=False,
                indent=2
            )
        ),
        encoding="utf-8"
    )

    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-06-E-01 DIAGNOSTICS")


if __name__ == "__main__":
    main()
