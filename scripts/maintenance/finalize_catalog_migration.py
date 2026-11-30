import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "src/rag"))

import migrate_catalog_volume as migration

from prepare_catalog_migration import (
    get_pause_states,
    restore_pause_states,
    save_json,
    timestamp
)

from test_catalog_backup import catalog_manifest

CATALOG = migration.CATALOG
VOLUME = migration.VOLUME

STATE_PATH = (
    ROOT / "data/backups/catalog/maintenance_state.json"
)

REPORT_DIR = ROOT / "docs/profiling"

REPORT_PATH = (
    REPORT_DIR / "catalog_migration_final_report.json"
)


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def load_report(name):

    report = load_json(
        REPORT_DIR / name
    )

    assert report["status"] == "PASS"

    return report


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def candidates():

    output = migration.run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--filter",
        "label=com.docker.compose.service=iceberg-rest"
    )

    return [
        migration.inspect(item)
        for item in output.splitlines()
        if item
    ]


def project_volume_inventory():

    output = migration.run(
        "docker", "volume", "ls",
        "--format", "{{.Name}}"
    )

    return {
        name
        for name in output.splitlines()
        if name.startswith("cultureflow_")
    }


def other_containers():

    output = migration.run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow"
    )

    result = {}

    for container in output.splitlines():

        if not container:
            continue

        info = migration.inspect(container)

        labels = (
            info["Config"].get("Labels")
            or {}
        )

        if labels.get(
            "com.docker.compose.service"
        ) == "iceberg-rest":
            continue

        result[info["Name"]] = info["Id"]

    return result


def verify_volume(info):

    mounts = [
        mount
        for mount in info["Mounts"]
        if (
            mount["Type"] == "volume"
            and mount["Name"] == VOLUME
            and mount["Destination"] == "/catalog"
            and mount["RW"] is True
        )
    ]

    assert len(mounts) == 1


def verify_compose_ownership():

    info = migration.inspect(CATALOG)

    assert info["State"]["Running"]

    labels = (
        info["Config"].get("Labels")
        or {}
    )

    assert labels.get(
        "com.docker.compose.project"
    ) == "cultureflow"

    assert labels.get(
        "com.docker.compose.service"
    ) == "iceberg-rest"

    assert labels.get(
        "com.docker.compose.config-hash"
    )

    assert labels.get(
        "com.docker.compose.container-number"
    ) == "1"

    discovered = migration.compose(
        "ps", "-aq", "iceberg-rest"
    ).splitlines()

    assert discovered == [info["Id"]]

    assert len(candidates()) == 1

    verify_volume(info)

    return info


def safe_remove(name, expected_id):

    info = migration.inspect(name)

    assert info["Id"] == expected_id

    assert not info["State"]["Running"]

    migration.run(
        "docker", "rm", name
    )


def main():

    started = time.monotonic()

    print("===== CATALOG MIGRATION FINALIZATION =====")

    state = load_json(STATE_PATH)

    assert state["status"] == (
        "MIGRATED_PENDING_VALIDATION"
    )

    evidence = load_report(
        "catalog_volume_migration_report.json"
    )

    ownership = load_report(
        "catalog_compose_ownership_report.json"
    )

    assert ownership[
        "duplicate_service_labels"
    ] is True

    assert ownership[
        "configured_image_matches_running"
    ] is True

    migration.assert_idle()

    print("[PASS] TC01 Maintenance and migration evidence")

    backup_path = ROOT / state["backup_path"]

    assert sha256(backup_path) == (
        state["backup_sha256"]
    )

    expected = load_json(
        ROOT / state["manifest_path"]
    )

    assert catalog_manifest() == expected

    print("[PASS] TC02 Verified database backup")

    current = migration.inspect(CATALOG)

    current_id = current["Id"]

    assert current_id == evidence["new_catalog_id"]

    rollback_name = evidence["rollback_container"]

    rollback = migration.inspect(
        rollback_name
    )

    assert rollback["Id"] == (
        evidence["original_catalog_id"]
    )

    assert not rollback["State"]["Running"]

    assert {
        item["Id"]
        for item in candidates()
    } == {
        current_id,
        rollback["Id"]
    }

    verify_volume(current)

    volumes_before = project_volume_inventory()

    containers_before = other_containers()

    assert VOLUME in volumes_before

    print("[PASS] TC03 Resource identity verified")

    config = migration.verify_compose()

    image_name = config["services"][
        "iceberg-rest"
    ]["image"]

    image_id = migration.run(
        "docker", "image", "inspect",
        image_name,
        "--format", "{{.Id}}"
    )

    assert image_id == current["Image"]

    before_counts = migration.verify_tables(
        expected
    )

    assert before_counts == (
        evidence["table_counts"]
    )

    print("[PASS] TC04 Pre-cutover table reconciliation")

    # Preserve the stopped original container
    # as a local recovery image.

    recovery_image = (
        "cultureflow/catalog-rollback:"
        + state["migration_session"]
    )

    existing = subprocess.run(
        [
            "docker", "image",
            "inspect", recovery_image
        ],
        capture_output=True
    )

    assert existing.returncode != 0, (
        "RECOVERY_IMAGE_ALREADY_EXISTS"
    )

    recovery_id = migration.run(
        "docker", "commit",
        "--change",
        "LABEL com.docker.compose.project=",
        "--change",
        "LABEL com.docker.compose.service=",
        rollback_name,
        recovery_image,
        timeout=300
    )

    saved_id = migration.run(
        "docker", "image", "inspect",
        recovery_image,
        "--format", "{{.Id}}"
    )

    assert saved_id == recovery_id

    print("[PASS] TC05 Local rollback image preserved")

    state.update({
        "status": "FINALIZING",
        "recovery_image": recovery_image,
        "recovery_image_id": recovery_id,
        "finalization_started_at": timestamp()
    })

    save_json(STATE_PATH, state)

    dag_resume_started = False

    try:

        migration.assert_idle()

        assert catalog_manifest() == expected

        # Remove only the verified old container.

        safe_remove(
            rollback_name,
            rollback["Id"]
        )

        print("[PASS] TC06 Stale Compose ownership removed")

        # The active catalog is already backed by
        # the verified external named volume.

        migration.run(
            "docker", "stop",
            "--time", "30",
            CATALOG
        )

        safe_remove(
            CATALOG,
            current_id
        )

        assert not candidates()

        assert VOLUME in project_volume_inventory()

        print("[PASS] TC07 Catalog volume retained")

        # Create only iceberg-rest.
        # Never recreate its dependencies.

        migration.compose(
            "up",
            "-d",
            "--no-deps",
            "--pull", "never",
            "iceberg-rest"
        )

        migration.wait_catalog()

        managed = verify_compose_ownership()

        assert managed["Image"] == image_id

        assert managed["Id"] != current_id

        print("[PASS] TC08 Compose-managed catalog created")

        after_counts = migration.verify_tables(
            expected
        )

        assert after_counts == before_counts

        print("[PASS] TC09 Full table reconciliation")

        assert project_volume_inventory() == (
            volumes_before
        )

        assert other_containers() == (
            containers_before
        )

        print("[PASS] TC10 Other infrastructure preserved")

        assert sha256(backup_path) == (
            state["backup_sha256"]
        )

        assert catalog_manifest() == expected

        migration.assert_idle()

        print("[PASS] TC11 Final maintenance validation")

        state.update({
            "status": "VALIDATED_PENDING_RESUME",
            "managed_catalog_id": managed["Id"],
            "validated_at": timestamp()
        })

        save_json(STATE_PATH, state)

        # Once DAGs resume, never restore an
        # older catalog database automatically.

        dag_resume_started = True

        restore_pause_states(
            state["original_dag_pause_states"]
        )

        assert get_pause_states() == (
            state["original_dag_pause_states"]
        )

        print("[PASS] TC12 Original DAG states restored")

        report = {
            "task": "TASK-050-03-03-D-02",
            "status": "PASS",
            "test_cases": 12,
            "passed": 12,
            "failed": 0,
            "catalog_volume": VOLUME,
            "catalog_database": migration.DATABASE,
            "catalog_container_id": managed["Id"],
            "compose_managed": True,
            "compose_recreation_verified": True,
            "duplicate_service_labels": False,
            "namespace_count": len(
                expected["namespaces"]
            ),
            "table_count": len(after_counts),
            "metadata_mismatches": 0,
            "row_count_mismatches": 0,
            "table_counts": after_counts,
            "other_containers_preserved": True,
            "existing_volumes_preserved": True,
            "backup_sha256": state["backup_sha256"],
            "recovery_image": recovery_image,
            "maintenance_mode": False,
            "dag_pause_states": get_pause_states(),
            "duration_seconds": round(
                time.monotonic() - started,
                3
            ),
            "checked_at": timestamp()
        }

        save_json(REPORT_PATH, report)

        state.update({
            "status": "COMPLETED",
            "completed_at": timestamp()
        })

        save_json(STATE_PATH, state)

        print("\n===== FINAL MIGRATION SUMMARY =====")
        print("TEST_CASES: 12")
        print("PASSED: 12")
        print("FAILED: 0")
        print("COMPOSE_MANAGED: True")
        print("COMPOSE_RECREATION: PASS")
        print("DUPLICATE_SERVICE_LABELS: False")
        print("CATALOG_VOLUME:", VOLUME)
        print("NAMESPACES:", len(expected["namespaces"]))
        print("TABLES:", len(after_counts))
        print("METADATA_MISMATCHES: 0")
        print("ROW_COUNT_MISMATCHES: 0")
        print("OTHER_CONTAINERS_CHANGED: 0")
        print("VOLUMES_REMOVED: 0")
        print("RECOVERY_IMAGE:", recovery_image)
        print("MAINTENANCE_MODE: INACTIVE")
        print("DAG_STATES:", get_pause_states())
        print("REPORT:", REPORT_PATH)
        print("[SUCCESS] TASK-050-03-03-D-02")

    except BaseException:

        state["status"] = "RECOVERY_REQUIRED"

        state["failure_at"] = timestamp()

        state["dag_resume_started"] = (
            dag_resume_started
        )

        save_json(STATE_PATH, state)

        print("[CRITICAL] Finalization failed")

        print(
            "CATALOG_VOLUME_PRESERVED:",
            VOLUME in project_volume_inventory()
        )

        print("RECOVERY_IMAGE:", recovery_image)

        print("STATE_FILE:", STATE_PATH)

        if not dag_resume_started:

            print(
                "[INFO] DAGs remain paused. "
                "Review current catalog state."
            )

        else:

            print(
                "[WARNING] DAG resume may have started. "
                "Do not restore an older database."
            )

        raise


if __name__ == "__main__":
    main()
