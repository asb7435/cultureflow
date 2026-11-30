import sys
import json
import hashlib
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(
    0,
    str(ROOT / "scripts/maintenance")
)

from test_catalog_backup import catalog_manifest

from prepare_catalog_migration import (
    get_pause_states,
    get_active_runs,
    get_runner_states,
    save_json,
    timestamp
)

CATALOG = "cultureflow-iceberg-rest"
VOLUME = "cultureflow_iceberg_catalog_data"

STATE_PATH = (
    ROOT / "data/backups/catalog/maintenance_state.json"
)

MIGRATION_REPORT = (
    ROOT
    / "docs/profiling/catalog_volume_migration_report.json"
)

REPORT_PATH = (
    ROOT
    / "docs/profiling/catalog_compose_ownership_report.json"
)

FILES = [
    "docker-compose.yml",
    "docker-compose.airflow.yml",
    "docker-compose.runner.yml",
    "docker-compose.ingestion.yml",
    "docker-compose.cdc.yml",
    "docker-compose.rag.yml",
    "docker-compose.auth.yml",
    "docker-compose.vector.yml"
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

    for filename in FILES:

        command.extend(
            ["-f", filename]
        )

    return run(*command, *args)


def inspect(name):

    return json.loads(
        run("docker", "inspect", name)
    )[0]


def summarize(info):

    labels = (
        info["Config"].get("Labels")
        or {}
    )

    return {
        "name": info["Name"].lstrip("/"),
        "id": info["Id"],
        "image_id": info["Image"],
        "state": info["State"]["Status"],
        "project": labels.get(
            "com.docker.compose.project"
        ),
        "service": labels.get(
            "com.docker.compose.service"
        ),
        "config_hash": labels.get(
            "com.docker.compose.config-hash"
        ),
        "container_number": labels.get(
            "com.docker.compose.container-number"
        ),
        "has_compose_version_label": bool(
            labels.get(
                "com.docker.compose.version"
            )
        ),
        "mounts": [
            {
                "type": mount["Type"],
                "name": mount.get("Name"),
                "destination": mount["Destination"]
            }
            for mount in info["Mounts"]
        ]
    }


def main():

    print("===== CATALOG COMPOSE OWNERSHIP =====")

    state = json.loads(
        STATE_PATH.read_text(
            encoding="utf-8"
        )
    )

    migration = json.loads(
        MIGRATION_REPORT.read_text(
            encoding="utf-8"
        )
    )

    assert state["status"] == (
        "MIGRATED_PENDING_VALIDATION"
    )

    assert migration["status"] == "PASS"

    print("[PASS] TC01 Migration evidence")

    assert all(
        get_pause_states().values()
    )

    assert all(
        not rows
        for rows in get_active_runs().values()
    )

    assert all(
        row["busy"] is False
        for row in get_runner_states().values()
    )

    print("[PASS] TC02 Maintenance readiness")

    current = inspect(CATALOG)

    assert current["State"]["Running"]

    assert current["Id"] == (
        migration["new_catalog_id"]
    )

    assert any(
        mount["Type"] == "volume"
        and mount["Name"] == VOLUME
        and mount["Destination"] == "/catalog"
        and mount["RW"]
        for mount in current["Mounts"]
    )

    print("[PASS] TC03 Current catalog preserved")

    rollback_name = migration[
        "rollback_container"
    ]

    rollback = inspect(rollback_name)

    assert rollback["Id"] == (
        migration["original_catalog_id"]
    )

    assert not rollback["State"]["Running"]

    print("[PASS] TC04 Rollback container preserved")

    backup_path = ROOT / state["backup_path"]

    digest = hashlib.sha256(
        backup_path.read_bytes()
    ).hexdigest()

    assert digest == state["backup_sha256"]

    print("[PASS] TC05 Backup checksum")

    expected = json.loads(
        (
            ROOT / state["manifest_path"]
        ).read_text(encoding="utf-8")
    )

    assert catalog_manifest() == expected

    print("[PASS] TC06 Live catalog reconciliation")

    compose("config", "--quiet")

    config = json.loads(
        compose("config", "--format", "json")
    )

    service = config["services"]["iceberg-rest"]

    assert (
        service["environment"]["CATALOG_URI"]
        == "jdbc:sqlite:/catalog/catalog.sqlite"
    )

    assert config["volumes"][
        "iceberg_catalog_data"
    ]["name"] == VOLUME

    assert config["volumes"][
        "iceberg_catalog_data"
    ]["external"] is True

    print("[PASS] TC07 Persistent Compose configuration")

    configured_image = service["image"]

    image_id = run(
        "docker", "image", "inspect",
        configured_image,
        "--format", "{{.Id}}"
    )

    image_matches = (
        image_id == current["Image"]
    )

    print(
        "CONFIGURED_IMAGE_MATCH:",
        image_matches
    )

    print("[PASS] TC08 Local image inventory")

    candidates = run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--filter",
        "label=com.docker.compose.service=iceberg-rest"
    ).splitlines()

    inventory = [
        summarize(inspect(container))
        for container in candidates
        if container
    ]

    print("\n===== CATALOG OWNERSHIP INVENTORY =====")

    for item in inventory:

        print(
            json.dumps(
                item,
                ensure_ascii=False,
                indent=2
            )
        )

    compose_candidates = compose(
        "ps", "-aq", "iceberg-rest"
    ).splitlines()

    print(
        "COMPOSE_DISCOVERED_CONTAINERS:",
        json.dumps(compose_candidates)
    )

    print("[PASS] TC09 Compose ownership inventory")

    network = json.loads(
        run(
            "docker", "network", "inspect",
            "cultureflow_cultureflow-network"
        )
    )[0]

    endpoints = network.get(
        "Containers", {}
    )

    assert current["Id"] in endpoints

    print("[PASS] TC10 Catalog network membership")

    rollback_recognized = any(
        item["id"] == rollback["Id"]
        for item in inventory
    )

    report = {
        "task": "TASK-050-03-03-D-01",
        "status": "PASS",
        "scope": "READ_ONLY_OWNERSHIP_CHECK",
        "current_catalog": summarize(current),
        "rollback_catalog": summarize(rollback),
        "compose_candidates": compose_candidates,
        "label_candidates": inventory,
        "duplicate_service_labels": len(inventory) > 1,
        "rollback_recognized_by_labels":
            rollback_recognized,
        "configured_image_matches_running":
            image_matches,
        "namespace_count":
            len(expected["namespaces"]),
        "table_count":
            len(expected["tables"]),
        "maintenance_mode": True,
        "compose_recreation_performed": False,
        "dag_resumed": False,
        "checked_at": timestamp()
    }

    save_json(REPORT_PATH, report)

    print("\n===== COMPOSE OWNERSHIP SUMMARY =====")
    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")

    print(
        "LABEL_CANDIDATES:",
        len(inventory)
    )

    print(
        "DUPLICATE_SERVICE_LABELS:",
        report["duplicate_service_labels"]
    )

    print(
        "ROLLBACK_RECOGNIZED_BY_LABELS:",
        rollback_recognized
    )

    print(
        "CONFIGURED_IMAGE_MATCH:",
        image_matches
    )

    print("TABLE_COUNT:", report["table_count"])
    print("METADATA_MISMATCHES: 0")
    print("PERSISTENT_VOLUME: PASS")
    print("MAINTENANCE_MODE: ACTIVE")
    print("CONTAINERS_REMOVED: 0")
    print("VOLUMES_REMOVED: 0")
    print("DAG_RESUMED: False")
    print("REPORT:", REPORT_PATH)
    print("[SUCCESS] TASK-050-03-03-D-01")


if __name__ == "__main__":
    main()
