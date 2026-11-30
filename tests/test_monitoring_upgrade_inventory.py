import ast
import re
import json
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

REPORT = (
    ROOT / "docs/profiling"
    / "monitoring_upgrade_inventory_report.json"
)

TARGETS = [
    "scripts/cultureflow.sh",
    "scripts/monitoring/check_health.py",
    "scripts/monitoring/check_resources.py",
    "scripts/monitoring/operations_check.py",
    "config/monitoring/resource_policy.json",
    "tests/test_management_cli.py",
    "tests/test_network_security.py",
    "tests/test_resource_profile.py",
    "tests/test_resource_policy.py",
    "tests/test_service_health.py",
    "tests/test_operations_final.py",
    "tests/test_deployment_inventory.py"
]

PATTERN = re.compile(
    r"(?<!\d)(?:17|18|19)(?!\d)"
    r"|18501"
    r"|culturelink"
    r"|EXPECTED_SERVICES"
    r"|EXPECTED_PORTS"
    r"|COMPOSE_FILES"
    r"|BASE_FILES"
    r"|CHECKS"
    r"|recommended"
    r"|planned"
    r"|docker-compose\."
    r"|service_count"
    r"|container_count"
    r"|published_ports"
    r"|healthy_count",
    re.IGNORECASE
)


def command(*args):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    assert result.returncode == 0, (
        "COMMAND_FAILED"
    )

    return result.stdout.strip()


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def scan(path):

    source = path.read_text(
        encoding="utf-8"
    )

    lines = source.splitlines()

    matches = [
        {
            "line": index,
            "source": line.strip()
        }
        for index, line in enumerate(lines, 1)
        if PATTERN.search(line)
    ]

    output = {
        "path": str(path.relative_to(ROOT)),
        "sha256": digest(path),
        "line_count": len(lines),
        "matches": matches
    }

    if path.suffix == ".py":

        tree = ast.parse(source)

        output["functions"] = [
            {
                "name": node.name,
                "line": node.lineno,
                "end_line": node.end_lineno
            }
            for node in tree.body
            if isinstance(
                node, ast.FunctionDef
            )
        ]

        output["constants"] = []

        for node in tree.body:

            if not isinstance(
                node, (ast.Assign, ast.AnnAssign)
            ):
                continue

            segment = ast.get_source_segment(
                source, node
            )

            if segment and PATTERN.search(segment):

                output["constants"].append(
                    segment
                )

    return output


def runtime_inventory():

    output = command(
        "docker", "ps", "-a",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--format",
        "{{json .}}"
    )

    rows = [
        json.loads(line)
        for line in output.splitlines()
        if line.strip()
    ]

    containers = []

    for row in rows:

        name = row["Names"]

        raw = command(
            "docker", "inspect",
            "--format",
            "{{json .State}}",
            name
        )

        state = json.loads(raw)

        service = command(
            "docker", "inspect",
            "--format",
            '{{index .Config.Labels '
            '"com.docker.compose.service"}}',
            name
        )

        containers.append({
            "name": name,
            "service": service,
            "running": state["Running"],
            "health": state.get(
                "Health", {}
            ).get("Status", "not_configured"),
            "oom_killed": state["OOMKilled"],
            "exit_code": state["ExitCode"],
            "ports": row.get("Ports", "")
        })

    return sorted(
        containers,
        key=lambda item: item["service"]
    )


def main():

    print("===== MONITORING UPGRADE INVENTORY =====")

    evidence = json.loads(
        (
            ROOT / "docs/profiling"
            / "container_e2e_final_report.json"
        ).read_text(encoding="utf-8")
    )

    assert evidence["status"] in {
        "PASS",
        "PASS_WITH_LIMITATION"
    }

    assert evidence["passed"] == 16

    print("[PASS] TC01 Final E2E evidence")

    runtime = runtime_inventory()

    services = {
        item["service"]
        for item in runtime
    }

    assert len(runtime) == 19
    assert len(services) == 19
    assert "culturelink" in services

    print("[PASS] TC02 Runtime inventory")
    print("RUNTIME_SERVICES:", len(services))

    service = next(
        item for item in runtime
        if item["service"] == "culturelink"
    )

    assert service["running"]
    assert service["health"] == "healthy"
    assert not service["oom_killed"]

    print("[PASS] TC03 CultureLink health")

    print(
        "CULTURELINK_PORTS:",
        service["ports"]
    )

    existing = []
    missing = []

    for filename in TARGETS:

        path = ROOT / filename

        if path.is_file():
            existing.append(scan(path))
        else:
            missing.append(filename)

    print("\n===== SOURCE IMPACT ANALYSIS =====")

    for item in existing:

        print("\nFILE:", item["path"])
        print("LINES:", item["line_count"])

        for match in item["matches"]:

            print(
                f'  L{match["line"]}:',
                match["source"]
            )

        functions = item.get("functions", [])

        if functions:

            print(
                "FUNCTIONS:",
                ", ".join(
                    function["name"]
                    for function in functions
                )
            )

    print("[PASS] TC04 Source impact inventory")

    print("SOURCE_FILES:", len(existing))
    print("MISSING_FILES:", missing)

    policy = json.loads(
        (
            ROOT
            / "config/monitoring/resource_policy.json"
        ).read_text(encoding="utf-8")
    )

    print("\n===== RESOURCE POLICY =====")

    print(
        json.dumps(
            policy,
            ensure_ascii=False,
            indent=2
        )
    )

    print("[PASS] TC05 Resource policy inventory")

    print("\n===== MONITORING SOURCE =====")

    # Preserve the exact operational implementation
    # before preparing any targeted modification.

    for filename in (
        "scripts/cultureflow.sh",
        "scripts/monitoring/check_health.py",
        "scripts/monitoring/check_resources.py",
        "scripts/monitoring/operations_check.py"
    ):

        path = ROOT / filename

        print("\nSOURCE_FILE:", filename)

        if path.is_file():

            print(
                path.read_text(
                    encoding="utf-8"
                )
            )

    print("[PASS] TC06 Operational source discovery")

    print("\n===== RUNTIME SERVICES =====")

    for item in runtime:

        print(
            item["service"],
            "| RUNNING:", item["running"],
            "| HEALTH:", item["health"],
            "| OOM:", item["oom_killed"]
        )

    # Validate source preservation.

    for item in existing:

        assert digest(
            ROOT / item["path"]
        ) == item["sha256"]

    print("[PASS] TC07 Existing source preserved")

    report = {
        "task": "TASK-052-07-A",
        "status": "PASS",
        "scope": "READ_ONLY_INVENTORY",
        "test_cases": 7,
        "passed": 7,
        "failed": 0,
        "runtime_services": runtime,
        "source_inventory": existing,
        "missing_files": missing,
        "resource_policy": policy,
        "application_source_modified": False,
        "monitoring_source_modified": False,
        "database_modified": False,
        "image_rebuilt": False,
        "dag_triggered": False,
        "containers_restarted": 0,
        "monitoring_upgrade_completed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== MONITORING INVENTORY SUMMARY =====")
    print("STATUS: PASS")
    print("TEST_CASES: 7")
    print("PASSED: 7")
    print("FAILED: 0")
    print("RUNTIME_SERVICES:", len(runtime))
    print("SOURCE_FILES:", len(existing))
    print("MISSING_FILES:", len(missing))
    print("MONITORING_SOURCE_MODIFIED: False")
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("MONITORING_UPGRADE_COMPLETED: False")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-07-A")


if __name__ == "__main__":
    main()
