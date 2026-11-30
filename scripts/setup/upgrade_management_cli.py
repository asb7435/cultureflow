import ast
import json
import shutil
import subprocess

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

CLI = ROOT / "scripts/cultureflow.sh"
TEST = ROOT / "tests/test_management_cli.py"

SERVICE = "culturelink"
COMPOSE_FILE = "docker-compose.culturelink.yml"


def replace_exact(source, old, new, count=1):

    if source.count(old) != count:

        raise RuntimeError(
            "UNEXPECTED_SOURCE_STRUCTURE"
        )

    return source.replace(old, new)


def upgrade_cli(source):

    marker = "    " + COMPOSE_FILE

    if marker in source:

        return source

    source = replace_exact(
        source,
        "    docker-compose.vector.yml\n)",
        "    docker-compose.vector.yml\n"
        + marker + "\n)"
    )

    source = replace_exact(
        source,
        "CultureFlow Management CLI v1.0",
        "CultureFlow Management CLI v1.1"
    )

    return source


def upgrade_test(source):

    tree = ast.parse(source)

    assignments = [
        node for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id == "EXPECTED_SERVICES"
            for target in node.targets
        )
    ]

    assert len(assignments) == 1

    node = assignments[0]

    services = ast.literal_eval(node.value)

    assert isinstance(services, set)

    if SERVICE in services:

        assert len(services) == 19

        return source

    assert len(services) == 18

    services.add(SERVICE)

    replacement = (
        "EXPECTED_SERVICES = {\n"
        + "".join(
            f"    {name!r},\n"
            for name in sorted(services)
        )
        + "}\n"
    )

    lines = source.splitlines(keepends=True)

    lines[
        node.lineno - 1:node.end_lineno
    ] = [replacement]

    source = "".join(lines)

    source = replace_exact(
        source,
        "COMPOSE_FILES: 8",
        "COMPOSE_FILES: 9",
        count=2
    )

    source = replace_exact(
        source,
        "All 18 services",
        "All 19 services"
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

    print("===== MANAGEMENT CLI UPGRADE =====")

    evidence = json.loads(
        (
            ROOT / "docs/profiling"
            / "monitoring_upgrade_inventory_report.json"
        ).read_text(encoding="utf-8")
    )

    assert evidence["status"] == "PASS"
    assert evidence["passed"] == 7

    assert (ROOT / COMPOSE_FILE).is_file()

    print("[PASS] Upgrade prerequisites")

    original_cli = CLI.read_text(
        encoding="utf-8"
    )

    original_test = TEST.read_text(
        encoding="utf-8"
    )

    updated_cli = upgrade_cli(
        original_cli
    )

    updated_test = upgrade_test(
        original_test
    )

    compile(
        updated_test,
        str(TEST),
        "exec"
    )

    subprocess.run(
        ["bash", "-n"],
        input=updated_cli,
        text=True,
        check=True
    )

    print("[PASS] Updated source syntax")

    backup = (
        ROOT / "data/backups/service"
        / datetime.now().strftime(
            "management_cli_%Y%m%d_%H%M%S_%f"
        )
    )

    backup.mkdir(parents=True)

    shutil.copy2(
        CLI, backup / CLI.name
    )

    shutil.copy2(
        TEST, backup / TEST.name
    )

    print("[PASS] Original sources preserved")
    print("BACKUP:", backup)

    try:

        write_atomic(CLI, updated_cli)
        write_atomic(TEST, updated_test)

    except Exception:

        shutil.copy2(
            backup / CLI.name, CLI
        )

        shutil.copy2(
            backup / TEST.name, TEST
        )

        raise

    assert CLI.read_text(
        encoding="utf-8"
    ) == updated_cli

    assert TEST.read_text(
        encoding="utf-8"
    ) == updated_test

    print("[PASS] Management CLI v1.1")
    print("[PASS] CultureLink Compose integration")
    print("[PASS] Management test inventory updated")

    print("EXPECTED_COMPOSE_FILES: 9")
    print("EXPECTED_SERVICES: 19")


if __name__ == "__main__":
    main()
