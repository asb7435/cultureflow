import ast
import sys
import json
import time
import hashlib
import subprocess
import ipaddress

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "network_security_v2_report.json"
)

NETWORK = "cultureflow_cultureflow-network"

EXPECTED_PORTS = {
    "minio": {
        (19000, 9000, "tcp"),
        (19001, 9001, "tcp")
    },
    "iceberg-rest": {
        (18181, 8181, "tcp")
    },
    "trino": {
        (18080, 8080, "tcp")
    },
    "airflow-api-server": {
        (18081, 8080, "tcp")
    },
    "debezium": {
        (18083, 8083, "tcp")
    },
    "qdrant": {
        (16333, 6333, "tcp"),
        (16334, 6334, "tcp")
    },
    "ollama": {
        (11435, 11434, "tcp")
    },
    "mysql-proxy": {
        (13306, 3306, "tcp")
    },
    "culturelink": {
        (18501, 8501, "tcp")
    }
}

EXPECTED_SERVICES = {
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


def command(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            "COMMAND_FAILED"
        )

    return result.stdout.strip()


def read_report(filename):

    return json.loads(
        (REPORT_DIR / filename).read_text(
            encoding="utf-8"
        )
    )


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def save_report(data):

    temporary = REPORT.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)


def loopback(host):

    try:

        return ipaddress.ip_address(
            host
        ).is_loopback

    except ValueError:

        return False


def inspect_all():

    ids = command(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow"
    ).split()

    assert len(ids) == 19

    rows = json.loads(
        command(
            "docker", "inspect", *ids
        )
    )

    output = {}

    for row in rows:

        service = row["Config"]["Labels"][
            "com.docker.compose.service"
        ]

        assert service not in output

        output[service] = row

    assert set(output) == EXPECTED_SERVICES

    return output


def read_ports(container):

    bindings = (
        container["HostConfig"]
        .get("PortBindings") or {}
    )

    output = set()

    for target, hosts in bindings.items():

        port, protocol = target.split("/")

        for item in hosts or []:

            host = item["HostIp"]

            assert loopback(host), (
                "NON_LOOPBACK_PORT_BINDING"
            )

            output.add((
                int(item["HostPort"]),
                int(port),
                protocol
            ))

    return output


def read_active_ports(container):

    bindings = (
        container["NetworkSettings"]
        .get("Ports") or {}
    )

    output = set()

    for target, hosts in bindings.items():

        port, protocol = target.split("/")

        for item in hosts or []:

            assert loopback(
                item["HostIp"]
            ), "NON_LOOPBACK_ACTIVE_PORT"

            output.add((
                int(item["HostPort"]),
                int(port),
                protocol
            ))

    return output


def main():

    started = time.monotonic()

    print("===== NETWORK SECURITY V2 =====")

    historical = (
        REPORT_DIR / "network_security_report.json"
    )

    historical_hash = digest(historical)

    before = deployment.inspect_runtime()

    containers = inspect_all()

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

                message = str(error)

                if message.isidentifier():

                    row["error_code"] = message

        results.append(row)

        print(
            f'[{row["status"]}]',
            label,
            name,
            "|",
            json.dumps(
                row.get("details", {
                    "error_type": row.get("error_type"),
                    "error_code": row.get("error_code")
                }),
                ensure_ascii=False,
                default=str
            ),
            flush=True
        )

    def prerequisites():

        cli = read_report(
            "management_cli_v2_report.json"
        )

        monitoring = read_report(
            "monitoring_health_resource_v2_report.json"
        )

        final = read_report(
            "container_e2e_final_report.json"
        )

        assert cli["status"] == "PASS"
        assert cli["passed"] == 12

        assert monitoring["status"] == "PASS"
        assert monitoring["passed"] == 12

        assert final["passed"] == 16

        return {
            "cli_checks": "12/12",
            "monitoring_checks": "12/12",
            "e2e_checks": "16/16"
        }

    def inventory():

        assert set(containers) == EXPECTED_SERVICES

        assert sum(
            row["State"]["Running"]
            for row in containers.values()
        ) == 18

        return {
            "runtime_services": 19,
            "running_services": 18
        }

    def configured_ports():

        count = 0

        for name, row in containers.items():

            actual = read_ports(row)

            expected = EXPECTED_PORTS.get(
                name, set()
            )

            assert actual == expected, (
                "CONFIGURED_PORT_MISMATCH"
            )

            count += len(actual)

        assert count == 11

        return {
            "configured_published_ports": count,
            "unexpected_ports": 0
        }

    def active_ports():

        count = 0

        for name, row in containers.items():

            actual = read_active_ports(row)

            expected = EXPECTED_PORTS.get(
                name, set()
            )

            assert actual == expected, (
                "ACTIVE_PORT_MISMATCH"
            )

            count += len(actual)

        assert count == 11

        return {
            "active_published_ports": count,
            "all_ports_loopback_only": True
        }

    def internal_services():

        internal = (
            set(containers) - set(EXPECTED_PORTS)
        )

        assert len(internal) == 10

        for name in internal:

            assert not read_ports(
                containers[name]
            )

        return {
            "services_without_host_ports": len(internal),
            "internal_service_ports_exposed": 0
        }

    def network_membership():

        network = json.loads(
            command(
                "docker", "network", "inspect",
                NETWORK
            )
        )[0]

        assert network["Driver"] == "bridge"

        members = set(
            network["Containers"]
        )

        expected = {
            row["Id"]
            for row in containers.values()
            if row["State"]["Running"]
        }

        assert members == expected

        for row in containers.values():

            if not row["State"]["Running"]:

                continue

            assert set(
                row["NetworkSettings"]["Networks"]
            ) == {NETWORK}

        return {
            "network_driver": "bridge",
            "network_members": len(members),
            "unexpected_network_members": 0
        }

    def privileged_mode():

        for row in containers.values():

            assert not row["HostConfig"][
                "Privileged"
            ]

        return {
            "privileged_containers": 0
        }

    def host_namespace():

        for row in containers.values():

            config = row["HostConfig"]

            assert config["NetworkMode"] != "host"

            assert config.get("PidMode") != "host"

            assert config.get("IpcMode") != "host"

        return {
            "host_network_containers": 0,
            "host_pid_containers": 0,
            "host_ipc_containers": 0
        }

    def docker_socket():

        for row in containers.values():

            for mount in row.get("Mounts", []):

                for field in (
                    "Source", "Destination"
                ):

                    value = str(
                        mount.get(field, "")
                    )

                    assert not value.endswith(
                        "docker.sock"
                    )

        return {
            "direct_docker_socket_mounts": 0
        }

    def culturelink_security():

        row = containers["culturelink"]

        config = row["HostConfig"]

        assert row["Config"]["User"] == (
            "10001:10001"
        )

        assert "ALL" in (
            config.get("CapDrop") or []
        )

        options = (
            config.get("SecurityOpt") or []
        )

        assert any(
            item.startswith(
                "no-new-privileges"
            )
            for item in options
        )

        assert config["Memory"] == (
            512 * 1024 ** 2
        )

        assert config["NanoCpus"] == (
            1_000_000_000
        )

        assert not config["Privileged"]

        assert read_ports(row) == {
            (18501, 8501, "tcp")
        }

        return {
            "runtime_user": "10001:10001",
            "capabilities_dropped": "ALL",
            "no_new_privileges": True,
            "memory_limit_mib": 512,
            "cpu_limit": 1,
            "published_host": "127.0.0.1"
        }

    def deployment_identity():

        evidence = read_report(
            "container_e2e_final_report.json"
        )

        row = containers["culturelink"]

        assert row["Id"] == evidence["container_id"]

        assert row["Image"] == evidence["image_id"]

        assert row["State"]["Health"][
            "Status"
        ] == "healthy"

        return {
            "container_identity_verified": True,
            "image_identity_verified": True
        }

    def preservation():

        assert before == (
            deployment.inspect_runtime()
        )

        assert digest(historical) == historical_hash

        return {
            "infrastructure_unchanged": True,
            "historical_security_evidence_preserved": True
        }

    checks = [
        (1, "Upgrade prerequisites", prerequisites),
        (2, "Runtime inventory", inventory),
        (3, "Configured port security", configured_ports),
        (4, "Active port security", active_ports),
        (5, "Internal service exposure", internal_services),
        (6, "Shared network membership", network_membership),
        (7, "Privileged mode", privileged_mode),
        (8, "Host namespace isolation", host_namespace),
        (9, "Docker socket mount inspection", docker_socket),
        (10, "CultureLink runtime security", culturelink_security),
        (11, "Deployment identity", deployment_identity),
        (12, "Infrastructure and evidence preservation", preservation)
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
        "task": "TASK-052-07-D-01",
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "results": results,
        "runtime_services": len(containers),
        "historical_report_sha256": historical_hash,
        "external_reachability_tested": False,
        "database_modified": False,
        "image_rebuilt": False,
        "dag_triggered": False,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    save_report(report)

    print("\n===== NETWORK SECURITY V2 SUMMARY =====")
    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("RUNTIME_SERVICES:", len(containers))
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "NETWORK_SECURITY_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-07-D-01")


if __name__ == "__main__":
    main()
