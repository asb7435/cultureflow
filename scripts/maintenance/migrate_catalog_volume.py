import sys
import os
import json
import time
import uuid
import hashlib
import tempfile
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "src/rag"))

import test_catalog_backup as backup_tools

from feature_repository import FeatureRepository

from prepare_catalog_migration import (
    get_pause_states,
    get_active_runs,
    get_runner_states,
    save_json,
    timestamp
)

CATALOG = "cultureflow-iceberg-rest"
NETWORK = "cultureflow_cultureflow-network"
VOLUME = "cultureflow_iceberg_catalog_data"
DATABASE = "/catalog/catalog.sqlite"

BASE = ROOT / "docker-compose.yml"

STATE = (
    ROOT
    / "data/backups/catalog/maintenance_state.json"
)

REPORT = (
    ROOT
    / "docs/profiling/catalog_volume_migration_report.json"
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

SESSION_ID = uuid.uuid4().hex[:12]

OLD_CATALOG = (
    CATALOG + "-rollback-" + SESSION_ID
)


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
            + " ".join(args[:4])
        )

    return result.stdout.strip()


def inspect(name):

    return json.loads(
        run("docker", "inspect", name)
    )[0]


def exists(name):

    result = subprocess.run(
        ["docker", "inspect", name],
        capture_output=True,
        timeout=30
    )

    return result.returncode == 0


def compose(*args):

    command = [
        "docker", "compose",
        "--project-name", "cultureflow"
    ]

    for filename in FILES:
        command.extend(["-f", filename])

    return run(
        *command,
        *args,
        timeout=300
    )


def assert_idle():

    assert all(
        get_pause_states().values()
    ), "DAG_NOT_PAUSED"

    assert all(
        not rows
        for rows in get_active_runs().values()
    ), "ACTIVE_DAG_RUN_FOUND"

    assert all(
        item["busy"] is False
        for item in get_runner_states().values()
    ), "BUSY_RUNNER_FOUND"


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def wait_catalog():

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        try:

            data = backup_tools.rest_get(
                "/v1/config"
            )

            if isinstance(data, dict):
                return

        except Exception:
            pass

        time.sleep(2)

    raise TimeoutError(
        "CATALOG_STARTUP_TIMEOUT"
    )


def update_compose(source):

    lines = source.splitlines(
        keepends=True
    )

    starts = [
        index
        for index, line in enumerate(lines)
        if line.rstrip() == "  iceberg-rest:"
    ]

    assert len(starts) == 1

    start = starts[0]

    end = len(lines)

    for index in range(start + 1, len(lines)):

        line = lines[index]

        if (
            line.strip()
            and not line.lstrip().startswith("#")
            and not line.startswith("    ")
        ):

            end = index
            break

    block = "".join(
        lines[start:end]
    )

    assert "CATALOG_URI:" not in block

    assert "\n    volumes:" not in block

    anchor = (
        "      CATALOG_WAREHOUSE: "
        "s3://warehouse/\n"
    )

    assert block.count(anchor) == 1

    block = block.replace(
        anchor,
        anchor
        + "      CATALOG_URI: "
        + "jdbc:sqlite:/catalog/catalog.sqlite\n"
        + "      CATALOG_CATALOG__IMPL: "
        + "org.apache.iceberg.jdbc.JdbcCatalog\n",
        1
    )

    ports = "\n    ports:\n"

    assert block.count(ports) == 1

    block = block.replace(
        ports,
        "\n    volumes:\n"
        "      - iceberg_catalog_data:/catalog\n"
        "\n    ports:\n",
        1
    )

    lines[start:end] = [block]

    updated = "".join(lines)

    assert updated.count(
        "\nvolumes:\n"
    ) == 1

    assert (
        "\n  iceberg_catalog_data:"
        not in updated
    )

    updated = updated.replace(
        "\nvolumes:\n",
        "\nvolumes:\n"
        "  iceberg_catalog_data:\n"
        "    external: true\n"
        "    name: cultureflow_iceberg_catalog_data\n",
        1
    )

    return updated


def write_atomic(path, content):

    temporary = path.with_name(
        path.name + ".migration.tmp"
    )

    temporary.write_text(
        content,
        encoding="utf-8"
    )

    os.chmod(
        temporary,
        path.stat().st_mode & 0o777
    )

    temporary.replace(path)


def create_volume(image, backup_path):

    result = subprocess.run(
        ["docker", "volume", "inspect", VOLUME],
        capture_output=True,
        timeout=30
    )

    assert result.returncode != 0, (
        "TARGET_VOLUME_ALREADY_EXISTS"
    )

    run(
        "docker", "volume", "create",
        "--label",
        "cultureflow.purpose=iceberg-catalog",
        VOLUME
    )

    with tempfile.TemporaryDirectory() as directory:

        copy = (
            Path(directory) / "catalog.sqlite"
        )

        copy.write_bytes(
            backup_path.read_bytes()
        )

        os.chmod(copy, 0o644)

        run(
            "docker", "run",
            "--rm",
            "--network", "none",
            "--user", "0:0",
            "--entrypoint", "/bin/sh",
            "--mount",
            f"type=bind,source={copy},target=/backup/catalog.sqlite,readonly",
            "--mount",
            f"type=volume,source={VOLUME},target=/catalog",
            image,
            "-ec",
            """
test ! -e /catalog/catalog.sqlite

cp /backup/catalog.sqlite /catalog/catalog.sqlite

chown 1000:1000 /catalog
chown 1000:1000 /catalog/catalog.sqlite

chmod 700 /catalog
chmod 600 /catalog/catalog.sqlite
"""
        )


def verify_compose():

    compose("config", "--quiet")

    config = json.loads(
        compose("config", "--format", "json")
    )

    service = config["services"]["iceberg-rest"]

    assert (
        service["environment"]["CATALOG_URI"]
        == "jdbc:sqlite:" + DATABASE
    )

    assert any(
        mount.get("source") == "iceberg_catalog_data"
        and mount.get("target") == "/catalog"
        for mount in service.get("volumes", [])
    )

    assert (
        config["volumes"]["iceberg_catalog_data"]["name"]
        == VOLUME
    )

    assert len(config["services"]) == 18

    return config


def create_catalog(image, config, original):

    service = config["services"]["iceberg-rest"]

    with tempfile.TemporaryDirectory() as directory:

        env_path = Path(directory) / "catalog.env"

        environment = {}

        # Preserve image-provided Catalog and AWS settings.
        for entry in original["Config"]["Env"]:

            key, _, value = entry.partition("=")

            if key.startswith(
                ("CATALOG_", "AWS_")
            ):
                environment[key] = value

        environment.update(
            service["environment"]
        )

        assert all(
            isinstance(value, str)
            and "\n" not in value
            and "\r" not in value
            for value in environment.values()
        )

        env_path.write_text(
            "".join(
                f"{key}={value}\n"
                for key, value in environment.items()
            ),
            encoding="utf-8"
        )

        os.chmod(env_path, 0o600)

        run(
            "docker", "run",
            "-d",
            "--name", CATALOG,
            "--label",
            "cultureflow.migration.session="
            + SESSION_ID,
            "--label",
            "com.docker.compose.project=cultureflow",
            "--label",
            "com.docker.compose.service=iceberg-rest",
            "--network", NETWORK,
            "--network-alias", "iceberg-rest",
            "--publish",
            "127.0.0.1:18181:8181",
            "--env-file", str(env_path),
            "--mount",
            f"type=volume,source={VOLUME},target=/catalog",
            image
        )

    wait_catalog()


def verify_tables(expected):

    actual = backup_tools.catalog_manifest()

    assert actual == expected, (
        "CATALOG_MANIFEST_MISMATCH"
    )

    repository = FeatureRepository()

    counts = {}

    for item in actual["tables"]:

        parts = [
            "cultureflow",
            *item["namespace"],
            item["name"]
        ]

        identifier = ".".join(
            '"' + part.replace('"', '""') + '"'
            for part in parts
        )

        rows = repository.execute(
            f"SELECT COUNT(*) AS row_count FROM {identifier}"
        )

        assert len(rows) == 1

        name = ".".join(parts[1:])

        counts[name] = int(
            rows[0]["row_count"]
        )

        print(
            "TABLE:", name,
            "| ROWS:", counts[name]
        )

    return counts


def rollback(original_source, original_id):

    print("[WARNING] Starting catalog rollback")

    if exists(CATALOG):

        current = inspect(CATALOG)

        if current["Id"] != original_id:

            labels = (
                current["Config"].get("Labels")
                or {}
            )

            assert labels.get(
                "cultureflow.migration.session"
            ) == SESSION_ID, (
                "UNEXPECTED_CONTAINER"
            )

            run("docker", "rm", "-f", CATALOG)

    if exists(OLD_CATALOG):

        assert (
            inspect(OLD_CATALOG)["Id"]
            == original_id
        )

        run(
            "docker", "rename",
            OLD_CATALOG, CATALOG
        )

    write_atomic(
        BASE,
        original_source
    )

    compose("config", "--quiet")

    original = inspect(CATALOG)

    assert original["Id"] == original_id

    if not original["State"]["Running"]:

        run(
            "docker", "start", CATALOG
        )

    wait_catalog()

    print("[PASS] Original catalog restored")

    print(
        "[INFO] New volume retained "
        "for recovery inspection"
    )


def main():

    started = time.monotonic()

    print("===== CATALOG VOLUME MIGRATION =====")

    state = json.loads(
        STATE.read_text(encoding="utf-8")
    )

    assert state["status"] == "READY"

    assert_idle()

    original = inspect(CATALOG)

    original_id = original["Id"]

    assert original_id == (
        state["catalog_container_id"]
    )

    assert original["State"]["Running"]

    print("[PASS] TC01 Maintenance readiness")

    backup_path = ROOT / state["backup_path"]

    assert digest(backup_path) == (
        state["backup_sha256"]
    )

    expected = json.loads(
        (ROOT / state["manifest_path"]).read_text(
            encoding="utf-8"
        )
    )

    assert (
        backup_tools.catalog_manifest()
        == expected
    )

    print("[PASS] TC02 Latest backup verified")

    original_source = BASE.read_text(
        encoding="utf-8"
    )

    updated_source = update_compose(
        original_source
    )

    config_backup = (
        backup_path.parent
        / "docker-compose.pre-migration.yml"
    )

    config_backup.write_text(
        original_source,
        encoding="utf-8"
    )

    os.chmod(config_backup, 0o600)

    assert not exists(OLD_CATALOG)

    print("[PASS] TC03 Compose rollback backup")

    state.update({
        "status": "MIGRATING",
        "migration_session": SESSION_ID,
        "rollback_container": OLD_CATALOG,
        "compose_backup": str(
            config_backup.relative_to(ROOT)
        ),
        "target_volume": VOLUME
    })

    save_json(STATE, state)

    changed = False

    try:

        # Prepare the new volume first.

        create_volume(
            original["Image"],
            backup_path
        )

        print("[PASS] TC04 Catalog volume restored")

        # Validate configuration before cutover.

        changed = True

        write_atomic(
            BASE,
            updated_source
        )

        config = verify_compose()

        print("[PASS] TC05 Updated Compose validation")

        # Final check immediately before cutover.

        assert_idle()

        assert (
            backup_tools.catalog_manifest()
            == expected
        )

        before_counts = verify_tables(
            expected
        )

        print("[PASS] TC06 Pre-cutover reconciliation")

        # Preserve the original container.

        run(
            "docker", "stop",
            "--time", "30",
            CATALOG
        )

        run(
            "docker", "rename",
            CATALOG, OLD_CATALOG
        )

        assert (
            inspect(OLD_CATALOG)["Id"]
            == original_id
        )

        assert not (
            inspect(OLD_CATALOG)["State"]["Running"]
        )

        print("[PASS] TC07 Original catalog preserved")

        # Start a new catalog using the same image ID.

        create_catalog(
            original["Image"],
            config,
            original
        )

        current = inspect(CATALOG)

        assert current["Id"] != original_id

        assert current["Image"] == original["Image"]

        print("[PASS] TC08 New persistent catalog ready")

        assert any(
            mount["Type"] == "volume"
            and mount["Name"] == VOLUME
            and mount["Destination"] == "/catalog"
            and mount["RW"]
            for mount in current["Mounts"]
        )

        print("[PASS] TC09 Persistent volume mounted")

        after_counts = verify_tables(
            expected
        )

        assert before_counts == after_counts, (
            "TABLE_ROW_COUNT_MISMATCH"
        )

        print("[PASS] TC10 Full table reconciliation")

        assert_idle()

        assert (
            backup_tools.catalog_manifest()
            == expected
        )

        assert digest(backup_path) == (
            state["backup_sha256"]
        )

        print("[PASS] TC11 Maintenance and backup preserved")

        report = {
            "task": "TASK-050-03-03-C",
            "status": "PASS",
            "test_cases": 11,
            "passed": 11,
            "failed": 0,
            "catalog_volume": VOLUME,
            "catalog_database": DATABASE,
            "original_catalog_id": original_id,
            "new_catalog_id": current["Id"],
            "rollback_container": OLD_CATALOG,
            "backup_sha256": state["backup_sha256"],
            "table_count": len(after_counts),
            "namespace_count": len(
                expected["namespaces"]
            ),
            "metadata_mismatches": 0,
            "row_count_mismatches": 0,
            "table_counts": after_counts,
            "maintenance_mode": True,
            "compose_managed_recreation_verified": False,
            "original_volume_removed": False,
            "duration_seconds": round(
                time.monotonic() - started,
                3
            ),
            "checked_at": timestamp()
        }

        save_json(REPORT, report)

        state.update({
            "status": "MIGRATED_PENDING_VALIDATION",
            "new_catalog_id": current["Id"],
            "migrated_at": timestamp()
        })

        save_json(STATE, state)

        print("\n===== CATALOG MIGRATION SUMMARY =====")
        print("TEST_CASES: 11")
        print("PASSED: 11")
        print("FAILED: 0")
        print("CATALOG_VOLUME:", VOLUME)
        print("CATALOG_DATABASE:", DATABASE)
        print("NAMESPACES:", len(expected["namespaces"]))
        print("TABLES:", len(after_counts))
        print("METADATA_MISMATCHES: 0")
        print("ROW_COUNT_MISMATCHES: 0")
        print("ORIGINAL_CATALOG_PRESERVED: True")
        print("ROLLBACK_CONTAINER:", OLD_CATALOG)
        print("MAINTENANCE_MODE: ACTIVE")
        print("DAG_RESUMED: False")
        print("REPORT:", REPORT)
        print("[SUCCESS] TASK-050-03-03-C")

    except BaseException:

        if changed:

            try:

                rollback(
                    original_source,
                    original_id
                )

                state["status"] = (
                    "ROLLED_BACK_PENDING_REVIEW"
                )

            except BaseException:

                state["status"] = (
                    "RECOVERY_REQUIRED"
                )

                print(
                    "[CRITICAL] Automatic rollback failed"
                )

        else:

            state["status"] = (
                "PREPARATION_FAILED"
            )

        state["updated_at"] = timestamp()

        save_json(STATE, state)

        print("[WARNING] DAGs remain paused")

        raise


if __name__ == "__main__":

    main()
