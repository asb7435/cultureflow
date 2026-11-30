import ast
import json
import hashlib
import subprocess
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "docs/profiling"

CATALOG = "cultureflow-iceberg-rest"
SCHEDULER = "cultureflow-airflow-scheduler"
TARGET_VOLUME = "cultureflow_iceberg_catalog_data"

COMPOSE_FILES = [
    "docker-compose.yml",
    "docker-compose.airflow.yml",
    "docker-compose.runner.yml",
    "docker-compose.ingestion.yml",
    "docker-compose.cdc.yml",
    "docker-compose.rag.yml",
    "docker-compose.auth.yml",
    "docker-compose.vector.yml"
]

DAGS = [
    "cultureflow_bronze_silver",
    "cultureflow_cdc_pipeline"
]


def run(*args):
    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    if result.returncode != 0:
        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:4])
        )

    return result.stdout.strip()


def compose(*args):
    command = [
        "docker", "compose",
        "--project-name", "cultureflow"
    ]

    for filename in COMPOSE_FILES:
        command.extend(["-f", filename])

    command.extend(args)

    return run(*command)


def inspect(name):
    return json.loads(
        run("docker", "inspect", name)
    )[0]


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

    raise RuntimeError("JSON_OUTPUT_NOT_FOUND")


def load_report(filename):
    path = REPORT_DIR / filename

    assert path.is_file(), filename

    data = json.loads(
        path.read_text(encoding="utf-8")
    )

    assert data["status"] == "PASS", filename

    return data


def sha256(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def main():
    print("===== CATALOG MIGRATION PREFLIGHT =====")

    backup = load_report(
        "catalog_backup_report.json"
    )

    restore = load_report(
        "catalog_restore_report.json"
    )

    assert restore["restore_verified"] is True

    assert restore[
        "test_volume_persistence_verified"
    ] is True

    print("[PASS] TC01 Backup and restore evidence")

    backup_path = ROOT / backup["backup_path"]

    assert backup_path.is_file()

    assert sha256(backup_path) == (
        backup["backup_sha256"]
    )

    assert backup["backup_sha256"] == (
        restore["backup_sha256"]
    )

    print("[PASS] TC02 Verified backup checksum")

    info = inspect(CATALOG)

    assert info["State"]["Running"]

    print("[PASS] TC03 Production catalog running")

    print("CATALOG_IMAGE_ID:", info["Image"])
    print("CATALOG_USER:", info["Config"]["User"])
    print("CATALOG_RESTART_COUNT:", info["RestartCount"])

    config = json.loads(
        compose("config", "--format", "json")
    )

    service = config["services"]["iceberg-rest"]

    print("[PASS] TC04 Current Compose definition")

    safe_definition = {
        "image": service.get("image"),
        "container_name": service.get("container_name"),
        "ports": service.get("ports"),
        "volumes": service.get("volumes", []),
        "networks": service.get("networks"),
        "depends_on": service.get("depends_on"),
        "environment_keys": sorted(
            service.get("environment", {})
        ),
        "healthcheck_configured": bool(
            service.get("healthcheck")
        )
    }

    print(
        json.dumps(
            safe_definition,
            ensure_ascii=False,
            indent=2
        )
    )

    result = subprocess.run(
        [
            "docker", "volume",
            "inspect", TARGET_VOLUME
        ],
        capture_output=True,
        text=True,
        timeout=30
    )

    assert result.returncode != 0, (
        "TARGET_VOLUME_ALREADY_EXISTS_REVIEW_REQUIRED"
    )

    print("[PASS] TC05 Target volume not yet created")

    session = requests.Session()
    session.trust_env = False

    response = session.get(
        "http://127.0.0.1:18181/v1/namespaces",
        timeout=20
    )

    response.raise_for_status()

    namespaces = response.json()["namespaces"]

    table_count = 0

    for namespace in namespaces:
        assert len(namespace) == 1

        response = session.get(
            "http://127.0.0.1:18181/v1/namespaces/"
            + namespace[0]
            + "/tables",
            timeout=20
        )

        response.raise_for_status()

        table_count += len(
            response.json()["identifiers"]
        )

    print("[PASS] TC06 Live catalog accessibility")
    print("LIVE_NAMESPACES:", len(namespaces))
    print("LIVE_TABLES:", table_count)

    dag_rows = read_json(
        run(
            "docker", "exec", SCHEDULER,
            "airflow", "dags", "list",
            "-o", "json"
        )
    )

    assert isinstance(dag_rows, list)

    paused_states = {}

    for dag_id in DAGS:
        matches = [
            row for row in dag_rows
            if row.get("dag_id") == dag_id
        ]

        assert len(matches) == 1, dag_id

        paused_states[dag_id] = matches[0].get(
            "is_paused"
        )

    print("[PASS] TC07 DAG pause state inventory")

    print(
        "DAG_PAUSE_STATES:",
        json.dumps(paused_states)
    )

    active_runs = {}

    for dag_id in DAGS:
        rows = read_json(
            run(
                "docker", "exec", SCHEDULER,
                "airflow", "dags", "list-runs",
                dag_id,
                "-o", "json"
            )
        )

        assert isinstance(rows, list)

        active_runs[dag_id] = [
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

    print("[PASS] TC08 Active DAG run inventory")

    print(
        "ACTIVE_RUNS:",
        json.dumps(
            active_runs,
            ensure_ascii=False
        )
    )

    runners = {}

    for name in (
        "spark-runner",
        "ingestion-runner",
        "vector-runner"
    ):
        code = (
            "import json, urllib.request;"
            "r=urllib.request.urlopen("
            f"'http://{name}:8088/health',"
            "timeout=10);"
            "print(json.dumps(json.load(r)))"
        )

        data = json.loads(
            run(
                "docker", "exec", SCHEDULER,
                "python", "-c", code
            )
        )

        assert data["status"] == "healthy"

        runners[name] = {
            "status": data["status"],
            "busy": data.get("busy"),
            "version": data.get("version")
        }

    print("[PASS] TC09 Runner availability")

    print(
        "RUNNERS:",
        json.dumps(runners)
    )

    print("\n===== BASE COMPOSE CATALOG SOURCE =====")

    source = (
        ROOT / "docker-compose.yml"
    ).read_text(encoding="utf-8")

    lines = source.splitlines()

    start = next(
        index
        for index, line in enumerate(lines)
        if line.rstrip() == "  iceberg-rest:"
    )

    end = len(lines)

    for index in range(start + 1, len(lines)):
        line = lines[index]

        if (
            line.strip()
            and not line.lstrip().startswith("#")
            and (
                not line.startswith("  ")
                or (
                    line.startswith("  ")
                    and not line.startswith("    ")
                )
            )
        ):
            end = index
            break

    block = lines[start:end]

    for line in block:
        upper = line.upper()

        sensitive = any(
            word in upper
            for word in (
                "PASSWORD",
                "SECRET",
                "TOKEN",
                "ACCESS_KEY"
            )
        )

        if sensitive:
            if ":" in line:
                key = line.split(":", 1)[0]
                print(key + ": [REDACTED]")
            else:
                print("    [REDACTED]")
        else:
            print(line)

    print("[PASS] TC10 Catalog source inspected")

    busy = any(
        item["busy"] is not False
        for item in runners.values()
    )

    active_count = sum(
        len(rows)
        for rows in active_runs.values()
    )

    report = {
        "task": "TASK-050-03-03-A",
        "status": "PASS",
        "scope": "READ_ONLY_PREFLIGHT",
        "catalog_image_id": info["Image"],
        "catalog_container_id": info["Id"],
        "catalog_user": info["Config"]["User"],
        "backup_sha256": backup["backup_sha256"],
        "target_volume": TARGET_VOLUME,
        "live_namespace_count": len(namespaces),
        "live_table_count": table_count,
        "dag_pause_states": paused_states,
        "active_runs": active_runs,
        "active_run_count": active_count,
        "runners": runners,
        "runner_busy": busy,
        "catalog_service": safe_definition,
        "migration_performed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    path = (
        REPORT_DIR
        / "catalog_migration_preflight_report.json"
    )

    path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== MIGRATION PREFLIGHT SUMMARY =====")
    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")
    print("BACKUP_VERIFIED: PASS")
    print("RESTORE_VERIFIED: PASS")
    print("LIVE_TABLES:", table_count)
    print("ACTIVE_DAG_RUNS:", active_count)
    print("RUNNER_BUSY:", busy)
    print("TARGET_VOLUME_EXISTS: False")
    print("MIGRATION_PERFORMED: False")
    print("REPORT:", path)
    print("[SUCCESS] TASK-050-03-03-A")


if __name__ == "__main__":
    main()
