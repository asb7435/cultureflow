import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT = (
    ROOT / "docs/profiling"
    / "management_cli_v2_report.json"
)

CLI = ROOT / "scripts/cultureflow.sh"

EXPECTED = {
    "airflow-api-server",
    "airflow-dag-processor",
    "airflow-init",
    "airflow-postgres",
    "airflow-scheduler",
    "culturelink",
    "debezium",
    "iceberg-rest",
    "ingestion-runner",
    "kafka",
    "minio",
    "mysql",
    "mysql-proxy",
    "ollama",
    "qdrant",
    "spark",
    "spark-runner",
    "trino",
    "vector-runner"
}


def execute(*args, timeout=120):

    return subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )


def cli(*args):

    result = execute(
        "bash", str(CLI), *args
    )

    assert result.returncode == 0, (
        "CLI_COMMAND_FAILED"
    )

    return result.stdout


def main():

    started = time.monotonic()

    print("===== MANAGEMENT CLI V2 VALIDATION =====")

    before = deployment.inspect_runtime()

    results = []

    def test(number, name, function):

        label = f"TC{number:02d}"

        try:

            details = function() or {}

            row = {
                "id": label,
                "name": name,
                "status": "PASS",
                "details": details
            }

        except Exception as error:

            row = {
                "id": label,
                "name": name,
                "status": "FAIL",
                "error_type": type(error).__name__
            }

            if isinstance(error, AssertionError):

                code = str(error)

                if code.isidentifier():

                    row["error_code"] = code

        results.append(row)

        print(
            f'[{row["status"]}]',
            label,
            name,
            "|",
            json.dumps(
                row.get(
                    "details",
                    {
                        "error_type": row.get("error_type"),
                        "error_code": row.get("error_code")
                    }
                ),
                ensure_ascii=False
            ),
            flush=True
        )

    def verify_help():

        output = cli("help")

        assert "CLI v1.1" in output

        for command in (
            "status", "services", "validate",
            "resources", "health", "logs",
            "volumes", "network", "help"
        ):

            assert command in output

        return {"cli_version": "1.1"}

    def verify_compose():

        output = cli("validate")

        assert "COMPOSE_FILES: 9" in output

        return {
            "compose_files": 9,
            "configuration_valid": True
        }

    def verify_services():

        rows = [
            line.strip()
            for line in cli("services").splitlines()
            if line.strip()
        ]

        assert len(rows) == 19
        assert set(rows) == EXPECTED

        return {
            "configured_services": len(rows),
            "culturelink_included": True
        }

    def verify_runtime():

        assert set(before) == EXPECTED

        assert len(before) == 19

        assert sum(
            item["running"]
            for item in before.values()
        ) == 18

        assert not before[
            "airflow-init"
        ]["running"]

        assert before[
            "culturelink"
        ]["running"]

        info = deployment.inspect_container(
            "cultureflow-airflow-init"
        )

        assert info["State"]["ExitCode"] == 0

        return {
            "runtime_services": 19,
            "running_services": 18,
            "completed_init_services": 1
        }

    def verify_status():

        output = cli("status")

        assert "cultureflow-culturelink" in output

        return {
            "culturelink_visible_in_status": True
        }

    def verify_health():

        output = cli("health")

        lines = [
            line for line in output.splitlines()
            if line.strip().startswith(
                "cultureflow-culturelink"
            )
        ]

        assert len(lines) == 1

        assert "RESULT=HEALTHY" in lines[0]

        assert "TOTAL_CONTAINERS: 19" in output

        assert "RUNNING: 18" in output

        assert "COMPLETED_INIT: 1" in output

        assert "FAILED_OR_NOT_READY: 0" in output

        return {
            "docker_health_inventory": 19,
            "culturelink_health": "HEALTHY",
            "failed_or_not_ready": 0
        }

    def verify_resources():

        output = cli("resources")

        assert "cultureflow-culturelink" in output

        return {
            "culturelink_resource_visible": True
        }

    def verify_network():

        output = cli("network")

        assert (
            "NAME=cultureflow_cultureflow-network"
            in output
        )

        assert "DRIVER=bridge" in output

        result = execute(
            "docker", "network", "inspect",
            "cultureflow_cultureflow-network"
        )

        assert result.returncode == 0

        network = json.loads(
            result.stdout
        )[0]

        members = network["Containers"]

        assert any(
            row["Name"] == "cultureflow-culturelink"
            for row in members.values()
        )

        return {
            "network_members": len(members),
            "culturelink_network_membership": True
        }

    def verify_volume_inventory():

        output = cli("volumes")

        assert "VOLUME NAME" in output

        # The external Iceberg catalog volume may
        # not carry a Compose project label.

        result = execute(
            "docker", "volume", "inspect",
            "cultureflow_iceberg_catalog_data"
        )

        assert result.returncode == 0

        return {
            "project_volume_listing_available": True,
            "external_catalog_volume_exists": True
        }

    def verify_logs():

        result = execute(
            "bash", str(CLI),
            "logs", "culturelink"
        )

        assert result.returncode == 0

        # Do not print application logs because
        # they may contain sensitive user data.

        return {
            "culturelink_log_command_available": True,
            "log_content_exposed": False
        }

    def verify_safety():

        result = execute(
            "bash", str(CLI),
            "logs", "nonexistent-service"
        )

        assert result.returncode != 0

        output = cli("help")

        assert (
            "does not expose down, rm, prune"
            in output
        )

        source = CLI.read_text(
            encoding="utf-8"
        )

        assert "Unsupported command:" in source

        return {
            "unknown_service_rejected": True,
            "read_only_cli_policy_preserved": True
        }

    def verify_stability():

        after = deployment.inspect_runtime()

        assert before == after

        info = deployment.inspect_container(
            "cultureflow-culturelink"
        )

        assert not info["State"]["OOMKilled"]

        assert (
            info["State"]["Health"]["Status"]
            == "healthy"
        )

        return {
            "infrastructure_unchanged": True,
            "oom_killed": False,
            "restart_count": info["RestartCount"]
        }

    checks = [
        (1, "CLI help", verify_help),
        (2, "Combined Compose validation", verify_compose),
        (3, "Configured service inventory", verify_services),
        (4, "Runtime inventory", verify_runtime),
        (5, "CultureLink status", verify_status),
        (6, "Docker health inventory", verify_health),
        (7, "Resource visibility", verify_resources),
        (8, "Network membership", verify_network),
        (9, "Volume inventory", verify_volume_inventory),
        (10, "Log command", verify_logs),
        (11, "CLI safety policy", verify_safety),
        (12, "Infrastructure preservation", verify_stability)
    ]

    for number, name, function in checks:

        test(number, name, function)

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    status = (
        "PASS"
        if failed == 0
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-052-07-B",
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "cli_version": "1.1",
        "expected_compose_files": 9,
        "expected_services": 19,
        "results": results,
        "image_rebuilt": False,
        "database_modified": False,
        "dag_triggered": False,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    temporary = REPORT.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)

    print("\n===== MANAGEMENT CLI V2 SUMMARY =====")

    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("EXPECTED_COMPOSE_FILES: 9")
    print("EXPECTED_SERVICES: 19")
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("DAG_TRIGGERED: False")
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "MANAGEMENT_CLI_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-07-B")


if __name__ == "__main__":
    main()
