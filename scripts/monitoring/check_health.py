import sys
import json
import time
import argparse
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "scripts/maintenance"))

from feature_repository import FeatureRepository
from mysql_client import get_connection
from test_resource_profile import inspect_project
from prepare_catalog_migration import get_runner_states

REPORT = (
    ROOT / "docs/profiling/service_health_report.json"
)

SESSION = requests.Session()
SESSION.trust_env = False

EXPECTED_MODELS = {
    "bge-m3:latest",
    "qwen2.5:1.5b"
}

EXPECTED_SERVICES = {
    'airflow-api-server',
    'airflow-dag-processor',
    'airflow-init',
    'airflow-postgres',
    'airflow-scheduler',
    'culturelink',
    'debezium',
    'iceberg-rest',
    'ingestion-runner',
    'kafka',
    'minio',
    'mysql',
    'mysql-proxy',
    'ollama',
    'qdrant',
    'spark',
    'spark-runner',
    'trino',
    'vector-runner',
}

STATUS_PRIORITY = {
    "HEALTHY": 0,
    "DEGRADED": 1,
    "UNHEALTHY": 2
}


def run(*args, timeout=30):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            "SERVICE_COMMAND_FAILED"
        )

    return result.stdout.strip()


def get_json(url):

    response = SESSION.get(
        url,
        timeout=15
    )

    response.raise_for_status()

    return response.json()


def check_minio():

    response = SESSION.get(
        "http://127.0.0.1:19000/minio/health/ready",
        timeout=15
    )

    assert response.status_code == 200

    return {"ready": True}


def check_catalog():

    data = get_json(
        "http://127.0.0.1:18181/v1/namespaces"
    )

    namespaces = {
        ".".join(item)
        for item in data["namespaces"]
    }

    assert {
        "bronze",
        "silver",
        "gold",
        "ops",
        "quality"
    } <= namespaces

    return {
        "namespace_count": len(namespaces)
    }


def check_trino():

    repository = FeatureRepository()

    result = repository.execute(
        "SELECT 1 AS health_check"
    )

    assert len(result) == 1

    assert result[0]["health_check"] == 1

    rows = repository.execute(
        """
        SELECT COUNT(*) AS row_count
        FROM cultureflow.silver.events
        """
    )

    count = int(rows[0]["row_count"])

    assert count > 0

    return {
        "sql_verified": True,
        "silver_rows": count
    }


def check_spark():

    result = subprocess.run(
        [
            "docker", "exec",
            "cultureflow-spark",
            "/opt/spark/bin/spark-submit",
            "--version"
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=45
    )

    if result.returncode != 0:

        raise RuntimeError(
            "SPARK_LAUNCHER_FAILED"
        )

    output = result.stdout + result.stderr

    import re

    match = re.search(
        r"\bversion\s+(\d+\.\d+\.\d+)",
        output,
        flags=re.IGNORECASE
    )

    if not match:

        raise RuntimeError(
            "SPARK_VERSION_NOT_FOUND"
        )

    return {
        "spark_version": match.group(1),
        "launcher_available": True,
        "scope": "SPARK_LAUNCHER_ONLY"
    }


def check_mysql():

    output = run(
        "docker", "exec",
        "cultureflow-mysql",
        "sh", "-c",
        (
            'MYSQL_PWD="$MYSQL_PASSWORD" '
            'mysql -ucultureflow_app '
            '--batch --skip-column-names '
            'cultureflow_app '
            '-e "SELECT 1"'
        )
    )

    assert output.splitlines()[-1] == "1"

    return {"sql_verified": True}


def check_mysql_proxy():

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT 1 AS health_check"
            )

            row = cursor.fetchone()

            assert row["health_check"] == 1

    finally:

        connection.close()

    return {
        "proxy_sql_verified": True
    }


def check_postgres():

    output = run(
        "docker", "exec",
        "cultureflow-airflow-postgres",
        "sh", "-c",
        'pg_isready -U "$POSTGRES_USER" '
        '-d "$POSTGRES_DB"'
    )

    assert "accepting connections" in output

    return {"ready": True}


def check_kafka():

    output = run(
        "docker", "exec",
        "cultureflow-kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092",
        "--list",
        timeout=45
    )

    topics = set(output.splitlines())

    expected = {
        "cultureflow.cultureflow_app.users",
        "cultureflow.cultureflow_app.favorites",
        "cultureflow.cultureflow_app.user_events"
    }

    assert expected <= topics

    return {
        "required_topics": len(expected),
        "required_topics_available": True
    }


def check_debezium():

    base = "http://127.0.0.1:18083"

    connectors = get_json(
        base + "/connectors"
    )

    assert len(connectors) == 1

    from urllib.parse import quote

    data = get_json(
        base
        + "/connectors/"
        + quote(connectors[0], safe="")
        + "/status"
    )

    assert data["connector"]["state"] == "RUNNING"

    tasks = data["tasks"]

    assert tasks

    assert all(
        task["state"] == "RUNNING"
        for task in tasks
    )

    return {
        "connector_state": "RUNNING",
        "running_tasks": len(tasks)
    }


def check_qdrant():

    data = get_json(
        "http://127.0.0.1:16333"
        "/collections/cultureflow_events_v1"
    )

    result = data["result"]

    assert data["status"] == "ok"

    assert result["status"] == "green"

    assert result["points_count"] > 0

    return {
        "collection_status": result["status"],
        "points_count": result["points_count"]
    }


def check_ollama():

    data = get_json(
        "http://127.0.0.1:11435/api/tags"
    )

    models = {
        model.get("name") or model.get("model")
        for model in data["models"]
    }

    assert EXPECTED_MODELS <= models

    return {
        "required_models_available": True,
        "model_count": len(models),
        "scope": "MODEL_INVENTORY_ONLY"
    }


def airflow_health():

    data = get_json(
        "http://127.0.0.1:18081/api/v2/monitor/health"
    )

    return data


def check_airflow_component(component):

    data = airflow_health()

    item = data[component]

    assert item["status"] == "healthy"

    return {
        "component": component,
        "status": "healthy"
    }


def check_runner(name):

    data = get_runner_states()[name]

    assert data["status"] == "healthy"

    assert type(data["busy"]) is bool

    return {
        "ready": True,
        "busy": data["busy"]
    }


def check_init():

    data = json.loads(
        run(
            "docker", "inspect",
            "cultureflow-airflow-init"
        )
    )[0]["State"]

    assert data["Status"] == "exited"

    assert data["ExitCode"] == 0

    return {
        "initialization_completed": True
    }



def check_culturelink():

    response = SESSION.get(
        "http://127.0.0.1:18501/_stcore/health",
        timeout=15,
        allow_redirects=False
    )

    assert response.status_code == 200

    assert response.text.strip().lower() == "ok"

    return {
        "http_status": response.status_code,
        "ready": True,
        "scope": "STREAMLIT_HTTP_READINESS"
    }


CHECKS = {
    "culturelink": check_culturelink,
    "minio": check_minio,
    "iceberg-rest": check_catalog,
    "trino": check_trino,
    "spark": check_spark,
    "mysql": check_mysql,
    "mysql-proxy": check_mysql_proxy,
    "airflow-postgres": check_postgres,
    "kafka": check_kafka,
    "debezium": check_debezium,
    "qdrant": check_qdrant,
    "ollama": check_ollama,
    "airflow-api-server":
        lambda: check_airflow_component("metadatabase"),
    "airflow-scheduler":
        lambda: check_airflow_component("scheduler"),
    "airflow-dag-processor":
        lambda: check_airflow_component("dag_processor"),
    "airflow-init": check_init,
    "ingestion-runner":
        lambda: check_runner("ingestion-runner"),
    "spark-runner":
        lambda: check_runner("spark-runner"),
    "vector-runner":
        lambda: check_runner("vector-runner")
}


def evaluate(name, check, container):

    started = time.monotonic()

    result = {
        "service": name,
        "status": "HEALTHY",
        "details": {}
    }

    try:

        if container["oom_killed"]:

            raise RuntimeError("OOM_FLAG")

        if name != "airflow-init":

            assert container["running"]

        result["details"] = check()

    except Exception as error:

        result["status"] = "UNHEALTHY"

        # Exception text may contain credentials.
        # Record the exception type only.

        result["error_type"] = type(error).__name__

    result["duration_ms"] = round(
        (time.monotonic() - started) * 1000,
        2
    )

    return result


def overall_status(rows):

    if not rows:

        return "UNHEALTHY"

    return max(
        (row["status"] for row in rows),
        key=lambda value: STATUS_PRIORITY[value]
    )


def collect():

    containers = inspect_project()

    assert set(containers) == EXPECTED_SERVICES

    assert set(CHECKS) == EXPECTED_SERVICES

    rows = []

    for name, check in sorted(CHECKS.items()):

        row = evaluate(
            name,
            check,
            containers[name]
        )

        rows.append(row)

    return {
        "status": overall_status(rows),
        "services": rows,
        "service_count": len(rows),
        "healthy_count": sum(
            row["status"] == "HEALTHY"
            for row in rows
        ),
        "unhealthy_count": sum(
            row["status"] == "UNHEALTHY"
            for row in rows
        ),
        "containers_modified": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--strict",
        action="store_true"
    )

    args = parser.parse_args()

    report = collect()

    REPORT.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("===== SERVICE HEALTH MONITOR =====")

    for row in report["services"]:

        print(
            f'{row["service"]:24}'
            f' | {row["status"]:10}'
            f' | {row["duration_ms"]:8.2f} ms'
            f' | {row.get("error_type", "")}'
        )

    print("SYSTEM_STATUS:", report["status"])
    print("HEALTHY:", report["healthy_count"])
    print("UNHEALTHY:", report["unhealthy_count"])
    print("REPORT:", REPORT)

    if args.strict:

        sys.exit(
            STATUS_PRIORITY[report["status"]]
        )


if __name__ == "__main__":

    main()
