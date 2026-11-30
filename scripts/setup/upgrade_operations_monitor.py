import ast
import json
import shutil
import hashlib

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

OPERATIONS = (
    ROOT / "scripts/monitoring/operations_check.py"
)

TEST = ROOT / "tests/test_operations_final.py"

REPORT_DIR = ROOT / "docs/profiling"

OLD_NETWORK = "network_security_report.json"
NEW_NETWORK = "network_security_v2_report.json"

HISTORICAL_REPORTS = [
    OLD_NETWORK,
    "resource_profile_report.json",
    "deployment_final_report.json",
    "catalog_migration_final_report.json",
    "catalog_backup_report.json",
    "catalog_restore_report.json"
]


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def replace_exact(source, old, new):

    count = source.count(old)

    if count == 0 and new in source:

        return source

    assert count == 1, (
        "UNEXPECTED_SOURCE_STRUCTURE",
        old,
        count
    )

    return source.replace(old, new, 1)


def upgrade_operations(source):

    source = replace_exact(
        source,
        '"test_network_security.py"',
        '"test_network_security_v2.py"'
    )

    source = replace_exact(
        source,
        '"network_security_report.json"',
        '"network_security_v2_report.json"'
    )

    tree = ast.parse(source)

    matches = [
        node
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id == "SECURITY_TESTS"
            for target in node.targets
        )
    ]

    assert len(matches) == 1

    tests = ast.literal_eval(
        matches[0].value
    )

    assert (
        "NETWORK_SECURITY",
        "test_network_security_v2.py",
        NEW_NETWORK
    ) in tests

    assert len(tests) == 3

    return source


def upgrade_test(source):

    source = replace_exact(
        source,
        ']["healthy_count"] == 18',
        ']["healthy_count"] == 19'
    )

    source = replace_exact(
        source,
        '"healthy_services": 18',
        '"healthy_services": 19'
    )

    source = replace_exact(
        source,
        "HEALTHY_SERVICES: 18",
        "HEALTHY_SERVICES: 19"
    )

    # Preserve the legacy network report.
    # Current operational evidence uses V2.

    source = source.replace(
        '"network_security_report.json"',
        '"network_security_v2_report.json"'
    )

    return source


def write_atomic(path, source):

    temporary = path.with_suffix(
        path.suffix + ".upgrade.tmp"
    )

    temporary.write_text(
        source,
        encoding="utf-8"
    )

    temporary.chmod(
        path.stat().st_mode & 0o777
    )

    temporary.replace(path)


def main():

    print("===== OPERATIONS MONITOR UPGRADE =====")

    security = json.loads(
        (
            REPORT_DIR / NEW_NETWORK
        ).read_text(encoding="utf-8")
    )

    assert security["status"] == "PASS"
    assert security["passed"] == 12
    assert security["runtime_services"] == 19

    print("[PASS] Network security prerequisites")

    original = {
        OPERATIONS: OPERATIONS.read_text(
            encoding="utf-8"
        ),
        TEST: TEST.read_text(
            encoding="utf-8"
        )
    }

    updated = {
        OPERATIONS: upgrade_operations(
            original[OPERATIONS]
        ),
        TEST: upgrade_test(
            original[TEST]
        )
    }

    for path, source in updated.items():

        compile(
            source,
            str(path),
            "exec"
        )

    print("[PASS] Updated source syntax")

    hashes = {
        name: digest(REPORT_DIR / name)
        for name in HISTORICAL_REPORTS
    }

    backup = (
        ROOT / "data/backups/service"
        / datetime.now().strftime(
            "operations_monitor_%Y%m%d_%H%M%S_%f"
        )
    )

    backup.mkdir(parents=True)

    for path in original:

        destination = (
            backup / path.relative_to(ROOT)
        )

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        shutil.copy2(path, destination)

    for filename in (
        "operations_check_report.json",
        "security_operations_final_report.json",
        "network_security_v2_report.json",
        "environment_configuration_report.json",
        "secret_exposure_v2_report.json"
    ):

        path = REPORT_DIR / filename

        if path.exists():

            destination = (
                backup / "reports" / filename
            )

            destination.parent.mkdir(
                parents=True,
                exist_ok=True
            )

            shutil.copy2(path, destination)

    print("[PASS] Original source and reports preserved")
    print("BACKUP:", backup)

    try:

        for path, source in updated.items():

            write_atomic(path, source)

    except Exception:

        for path in original:

            shutil.copy2(
                backup / path.relative_to(ROOT),
                path
            )

        raise

    assert all(
        digest(REPORT_DIR / name) == value
        for name, value in hashes.items()
    )

    manifest = {
        "historical_report_sha256": hashes,
        "backup_directory": str(backup),
        "network_security_version": "2.0",
        "expected_services": 19
    }

    (
        REPORT_DIR
        / "operations_monitor_upgrade_manifest.json"
    ).write_text(
        json.dumps(
            manifest,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("[PASS] Network security V2 registered")
    print("[PASS] Operations regression updated")
    print("[PASS] Historical reports preserved")

    print("EXPECTED_HEALTH_SERVICES: 19")
    print("OPERATIONS_COMPONENTS: 7")


if __name__ == "__main__":
    main()
