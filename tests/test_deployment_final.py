import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

sys.path.insert(
    0,
    str(ROOT / "scripts/maintenance")
)

from feature_repository import FeatureRepository

from prepare_catalog_migration import (
    get_pause_states,
    read_json,
    save_json,
    timestamp
)

import migrate_catalog_volume as migration


REPORT_DIR = ROOT / "docs/profiling"

REPORT_PATH = (
    REPORT_DIR / "deployment_final_report.json"
)

CATALOG = "cultureflow-iceberg-rest"

VOLUME = "cultureflow_iceberg_catalog_data"

QDRANT_URL = "http://127.0.0.1:16333"

COLLECTION = "cultureflow_events_v1"

SESSION = requests.Session()
SESSION.trust_env = False

EXPECTED_VOLUMES = {
    "cultureflow_airflow_postgres_data",
    "cultureflow_cdc_kafka_data",
    "cultureflow_cdc_mysql_data",
    "cultureflow_minio_data",
    "cultureflow_ollama_data",
    "cultureflow_qdrant_data",
    "cultureflow_spark_ivy",
    "cultureflow_iceberg_catalog_data"
}


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def load_report(name):

    data = load_json(
        REPORT_DIR / name
    )

    assert data["status"] == "PASS", name

    return data


def run(*args, timeout=180):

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


def get_json(url):

    response = SESSION.get(
        url,
        timeout=20
    )

    response.raise_for_status()

    return response.json()


def verify_spark():

    code = """
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CultureFlowDeploymentValidation")
    .getOrCreate()
)

try:
    tables = [
        "cultureflow.silver.events",
        "cultureflow.gold.event_recommendation",
        "cultureflow.bronze.cdc_events"
    ]

    for table in tables:
        count = spark.table(table).count()
        assert count > 0
        print(
            "VERIFIED_TABLE:",
            table,
            "| ROWS:",
            count,
            flush=True
        )

    print(
        "[SUCCESS] Spark catalog query",
        flush=True
    )
finally:
    spark.stop()
"""

    import tempfile
    import uuid

    remote = (
        "/tmp/deployment-validation-"
        + uuid.uuid4().hex
        + ".py"
    )

    with tempfile.TemporaryDirectory() as directory:

        source = (
            Path(directory)
            / "deployment_validation.py"
        )

        source.write_text(
            code,
            encoding="utf-8"
        )

        run(
            "docker", "cp",
            str(source),
            f"cultureflow-spark:{remote}"
        )

        try:

            result = subprocess.run(
                [
                    "docker", "exec",
                    "cultureflow-spark",
                    "/opt/spark/bin/spark-submit",
                    "--properties-file",
                    "/opt/cultureflow/config/spark-defaults.conf",
                    "--driver-memory", "1g",
                    remote
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=300
            )

            if result.returncode != 0:

                print(
                    "\n".join(
                        result.stderr.splitlines()[-30:]
                    )
                )

                raise RuntimeError(
                    "SPARK_QUERY_FAILED"
                )

            assert (
                "[SUCCESS] Spark catalog query"
                in result.stdout.splitlines()
            )

            for line in result.stdout.splitlines():

                if line.startswith(
                    "VERIFIED_TABLE:"
                ):
                    print(line)

        finally:

            run(
                "docker", "exec",
                "cultureflow-spark",
                "rm", "-f", remote
            )


def verify_gold_qdrant(repository):

    rows = repository.execute(
        """
        SELECT event_key
        FROM cultureflow.gold.event_recommendation
        """
    )

    expected = {
        row["event_key"]
        for row in rows
    }

    assert len(rows) == len(expected)

    actual = set()

    point_count = 0

    offset = None

    while True:

        payload = {
            "limit": 100,
            "with_payload": ["event_key"],
            "with_vector": False
        }

        if offset is not None:
            payload["offset"] = offset

        response = SESSION.post(
            QDRANT_URL
            + f"/collections/{COLLECTION}/points/scroll",
            json=payload,
            timeout=20
        )

        response.raise_for_status()

        result = response.json()["result"]

        for point in result["points"]:

            key = point["payload"]["event_key"]

            assert key not in actual

            actual.add(key)
            point_count += 1

        offset = result.get(
            "next_page_offset"
        )

        if offset is None:
            break

    missing = expected - actual

    extra = actual - expected

    assert not missing

    assert not extra

    assert point_count == len(rows)

    return {
        "gold_rows": len(rows),
        "qdrant_points": point_count,
        "missing_events": len(missing),
        "extra_events": len(extra)
    }


def main():

    started = time.monotonic()

    print("===== DEPLOYMENT FINAL VALIDATION =====")

    # TC01: Catalog migration evidence

    final = load_report(
        "catalog_migration_final_report.json"
    )

    assert final["compose_managed"] is True

    assert final[
        "compose_recreation_verified"
    ] is True

    assert final["metadata_mismatches"] == 0

    assert final["row_count_mismatches"] == 0

    state = load_json(
        ROOT
        / "data/backups/catalog/maintenance_state.json"
    )

    assert state["status"] == "COMPLETED"

    print("[PASS] TC01 Catalog migration evidence")

    # TC02: Combined Compose configuration

    config = migration.verify_compose()

    print("[PASS] TC02 Combined Compose configuration")

    # TC03: All expected services

    services = set(
        migration.compose(
            "config", "--services"
        ).splitlines()
    )

    assert len(services) == 18

    assert services == set(
        config["services"]
    )

    print("[PASS] TC03 All 18 services")

    # TC04: Persistent volumes

    for volume in sorted(EXPECTED_VOLUMES):

        run(
            "docker", "volume",
            "inspect", volume
        )

        print("VOLUME:", volume)

    assert len(
        config["volumes"]
    ) == 8

    print("[PASS] TC04 All 8 persistent volumes")

    # TC05: Compose-managed Catalog

    info = migration.inspect(CATALOG)

    labels = info["Config"]["Labels"]

    assert info["State"]["Running"]

    assert labels.get(
        "com.docker.compose.config-hash"
    )

    candidates = run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--filter",
        "label=com.docker.compose.service=iceberg-rest"
    ).splitlines()

    assert len(candidates) == 1

    assert info["Id"].startswith(
        candidates[0]
    )

    assert any(
        mount["Type"] == "volume"
        and mount["Name"] == VOLUME
        and mount["Destination"] == "/catalog"
        for mount in info["Mounts"]
    )

    print("[PASS] TC05 Single persistent catalog")

    # TC06: Airflow import errors

    output = run(
        "docker", "exec",
        "cultureflow-airflow-scheduler",
        "airflow", "dags",
        "list-import-errors",
        "-o", "json"
    )

    errors = read_json(output)

    assert errors == []

    print("[PASS] TC06 No Airflow import errors")

    # TC07: Scheduled DAGs restored

    states = get_pause_states()

    assert states == {
        "cultureflow_bronze_silver": False,
        "cultureflow_cdc_pipeline": False
    }

    print("[PASS] TC07 Production DAGs active")

    # TC08: MinIO readiness

    response = SESSION.get(
        "http://127.0.0.1:19000/minio/health/ready",
        timeout=20
    )

    assert response.status_code == 200

    print("[PASS] TC08 MinIO readiness")

    # TC09: Trino query

    repository = FeatureRepository()

    tables = [
        "silver.events",
        "gold.event_recommendation",
        "bronze.cdc_events",
        "ops.etl_run_history"
    ]

    counts = {}

    for table in tables:

        rows = repository.execute(
            "SELECT COUNT(*) AS row_count "
            f"FROM cultureflow.{table}"
        )

        count = int(
            rows[0]["row_count"]
        )

        assert count > 0

        counts[table] = count

        print(
            "TABLE:", table,
            "| ROWS:", count
        )

    print("[PASS] TC09 Trino catalog queries")

    # TC10: Spark query

    verify_spark()

    print("[PASS] TC10 Spark catalog queries")

    # TC11: Gold and Qdrant membership reconciliation

    vector = verify_gold_qdrant(
        repository
    )

    print(
        "GOLD_ROWS:",
        vector["gold_rows"]
    )

    print(
        "QDRANT_POINTS:",
        vector["qdrant_points"]
    )

    print("[PASS] TC11 Gold and Qdrant event keys")

    # TC12: Backup and restore evidence

    backup = load_report(
        "catalog_backup_report.json"
    )

    restore = load_report(
        "catalog_restore_report.json"
    )

    backup_path = (
        ROOT / backup["backup_path"]
    )

    digest = hashlib.sha256(
        backup_path.read_bytes()
    ).hexdigest()

    assert digest == backup["backup_sha256"]

    assert digest == restore["backup_sha256"]

    assert restore["restore_verified"]

    assert restore[
        "test_volume_persistence_verified"
    ]

    print("[PASS] TC12 Backup and restore evidence")

    report = {
        "task": "TASK-050-04",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "compose_files": 8,
        "services": len(services),
        "persistent_volumes": len(
            EXPECTED_VOLUMES
        ),
        "catalog_volume": VOLUME,
        "catalog_compose_managed": True,
        "catalog_recreation_verified": True,
        "airflow_import_errors": 0,
        "dag_pause_states": states,
        "trino_query_verified": True,
        "spark_query_verified": True,
        "table_counts": counts,
        "vector_reconciliation": vector,
        "backup_verified": True,
        "restore_verified": True,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": timestamp()
    }

    save_json(REPORT_PATH, report)

    print("\n===== DEPLOYMENT FINAL SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("COMPOSE_FILES: 8")
    print("SERVICES:", len(services))
    print("PERSISTENT_VOLUMES: 8")
    print("CATALOG_PERSISTENCE: PASS")
    print("COMPOSE_MANAGEMENT: PASS")
    print("TRINO_QUERY: PASS")
    print("SPARK_QUERY: PASS")
    print("AIRFLOW_DAGS: ACTIVE")
    print("AIRFLOW_IMPORT_ERRORS: 0")
    print("GOLD_ROWS:", vector["gold_rows"])
    print("QDRANT_POINTS:", vector["qdrant_points"])
    print("VECTOR_MISSING_EVENTS: 0")
    print("VECTOR_EXTRA_EVENTS: 0")
    print("BACKUP_RESTORE: PASS")
    print("REPORT:", REPORT_PATH)

    print("[SUCCESS] TASK-050-04")
    print("[SUCCESS] TASK-050 COMPLETE")


if __name__ == "__main__":

    main()
