import sys
import json
import socket
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

REPORT = (
    ROOT
    / "docs/profiling/culturelink_compose_report.json"
)

BASE_FILES = [
    "docker-compose.yml",
    "docker-compose.airflow.yml",
    "docker-compose.runner.yml",
    "docker-compose.ingestion.yml",
    "docker-compose.cdc.yml",
    "docker-compose.rag.yml",
    "docker-compose.auth.yml",
    "docker-compose.vector.yml"
]

SERVICE_FILE = "docker-compose.culturelink.yml"

NETWORK = "cultureflow_cultureflow-network"

EXPECTED_BACKENDS = {
    "trino",
    "qdrant",
    "ollama",
    "mysql"
}

EXPECTED_ENVIRONMENT = {
    "TZ": "Asia/Seoul",
    "CULTUREFLOW_TRINO_HOST": "trino",
    "CULTUREFLOW_TRINO_PORT": "8080",
    "CULTUREFLOW_QDRANT_URL": "http://qdrant:6333",
    "CULTUREFLOW_OLLAMA_URL": "http://ollama:11434",
    "CULTURELINK_MYSQL_HOST": "mysql",
    "CULTURELINK_MYSQL_PORT": "3306",
    "CULTURELINK_DEMO_MODE": "0"
}

ALLOWED_ENVIRONMENT = (
    set(EXPECTED_ENVIRONMENT)
    | {
        "CDC_MYSQL_APP_PASSWORD",
        "CULTURELINK_ACTIVITY_TRACKING"
    }
)


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        # Compose error output may contain secrets.
        # Do not expose raw environment configuration.

        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:3])
        )

    return result.stdout.strip()


def compose(files, *args):

    command = [
        "docker", "compose",
        "--project-name", "cultureflow"
    ]

    for filename in files:

        assert (ROOT / filename).is_file()

        command.extend(
            ["-f", filename]
        )

    return run(
        *command,
        *args
    )


def get_config(files):

    return json.loads(
        compose(
            files,
            "config",
            "--format", "json"
        )
    )


def inspect_runtime():

    ids = run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow"
    ).splitlines()

    assert ids

    containers = json.loads(
        run("docker", "inspect", *ids)
    )

    inventory = {}

    for info in containers:

        name = info["Config"]["Labels"][
            "com.docker.compose.service"
        ]

        assert name not in inventory

        inventory[name] = {
            "id": info["Id"],
            "running": info["State"]["Running"],
            "restart_count": info["RestartCount"],
            "started_at": info["State"]["StartedAt"]
        }

    return inventory


def port_available(port):

    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    ) as sock:

        try:

            sock.bind(
                ("127.0.0.1", port)
            )

        except OSError:

            return False

    return True


def main():

    started = datetime.now(
        ZoneInfo("Asia/Seoul")
    )

    print("===== CULTURELINK COMPOSE VALIDATION =====")

    before = inspect_runtime()

    # TC01: Previous image configuration evidence.

    image_report = json.loads(
        (
            ROOT
            / "docs/profiling/culturelink_image_configuration_report.json"
        ).read_text(encoding="utf-8")
    )

    assert image_report["status"] == "PASS"

    assert image_report["runtime_uid"] == 10001

    print("[PASS] TC01 Image configuration evidence")

    # TC02: Existing infrastructure.

    base = get_config(BASE_FILES)

    assert len(base["services"]) == 18

    assert set(before) == set(base["services"])

    print("[PASS] TC02 Existing infrastructure")

    # TC03: Combined Compose configuration.

    files = BASE_FILES + [SERVICE_FILE]

    compose(
        files,
        "config",
        "--quiet"
    )

    combined = get_config(files)

    assert len(combined["services"]) == 19

    assert set(combined["services"]) == (
        set(base["services"])
        | {"culturelink"}
    )

    service = combined["services"][
        "culturelink"
    ]

    print("[PASS] TC03 Combined 19-service configuration")

    # TC04: No changes to existing services.

    for name, configuration in base["services"].items():

        assert (
            combined["services"][name]
            == configuration
        ), (
            "EXISTING_SERVICE_CHANGED", name
        )

    assert combined["volumes"] == base["volumes"]

    assert combined["networks"] == base["networks"]

    print("[PASS] TC04 Existing infrastructure preserved")

    # TC05: Image and Dockerfile configuration.

    assert service["image"] == (
        "cultureflow/culturelink:1.0.0"
    )

    assert service["container_name"] == (
        "cultureflow-culturelink"
    )

    assert Path(
        service["build"]["context"]
    ).resolve() == ROOT

    assert service["build"]["dockerfile"] == (
        "docker/culturelink/Dockerfile"
    )

    assert not service["build"].get("args")

    print("[PASS] TC05 Image build configuration")

    # TC06: Runtime environment allowlist.

    environment = service["environment"]

    assert set(environment) == ALLOWED_ENVIRONMENT

    for key, expected in EXPECTED_ENVIRONMENT.items():

        assert environment[key] == expected, key

    assert environment["CDC_MYSQL_APP_PASSWORD"]

    assert environment[
        "CULTURELINK_ACTIVITY_TRACKING"
    ] in ("0", "1")

    print("[PASS] TC06 Runtime environment allowlist")

    # TC07: Internal backend connections.

    assert set(
        service["depends_on"]
    ) == EXPECTED_BACKENDS

    assert set(
        service["networks"]
    ) == {"cultureflow-network"}

    assert combined["networks"][
        "cultureflow-network"
    ]["name"] == NETWORK

    for name in EXPECTED_BACKENDS:

        assert name in combined["services"]

        assert before[name]["running"]

    print("[PASS] TC07 Backend network configuration")

    # TC08: Host port binding.

    ports = service["ports"]

    assert len(ports) == 1

    port = ports[0]

    assert port["host_ip"] == "127.0.0.1"

    assert int(port["published"]) == 18501

    assert int(port["target"]) == 8501

    assert port["protocol"] == "tcp"

    assert port_available(18501), (
        "HOST_PORT_ALREADY_IN_USE"
    )

    print("[PASS] TC08 Loopback port and availability")

    # TC09: Resource limits.

    memory_limit = int(
        service["mem_limit"]
    )

    assert memory_limit == 512 * 1024 ** 2

    assert float(service["cpus"]) == 1.0

    print("[PASS] TC09 Memory and CPU limits")

    # TC10: Container security policy.

    assert service["user"] == "10001:10001"

    assert not service.get("privileged", False)

    assert set(
        service.get("cap_drop", [])
    ) == {"ALL"}

    assert any(
        item.startswith("no-new-privileges")
        and item.split(
            ":" if ":" in item else "=",
            1
        )[-1] == "true"
        for item in service["security_opt"]
    )

    assert service.get("network_mode") != "host"

    assert not service.get("volumes")

    assert not service.get("devices")

    assert service["init"] is True

    print("[PASS] TC10 Container security configuration")

    # TC11: Health check and log rotation.

    health = service["healthcheck"]

    assert health["test"][0] == "CMD"

    assert any(
        "/_stcore/health" in item
        for item in health["test"]
    )

    assert health["retries"] == 3

    assert service["restart"] == (
        "unless-stopped"
    )

    logging = service["logging"]

    assert logging["driver"] == "json-file"

    assert logging["options"]["max-size"] == "10m"

    assert str(
        logging["options"]["max-file"]
    ) == "3"

    print("[PASS] TC11 Health and logging configuration")

    # TC12: Existing container lifecycle unchanged.

    after = inspect_runtime()

    assert before == after

    assert "culturelink" not in after

    print("[PASS] TC12 Runtime infrastructure unchanged")

    report = {
        "task": "TASK-052-04",
        "status": "PASS",
        "scope": "STATIC_COMPOSE_CONFIGURATION",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "compose_files": len(files),
        "existing_services": len(base["services"]),
        "configured_services": len(combined["services"]),
        "runtime_services": len(after),
        "new_service": "culturelink",
        "image": service["image"],
        "host_port": 18501,
        "container_port": 8501,
        "host_binding": "127.0.0.1",
        "memory_limit_mib": 512,
        "cpu_limit": 1.0,
        "runtime_user": service["user"],
        "backend_services": sorted(EXPECTED_BACKENDS),
        "runtime_environment_keys": sorted(
            ALLOWED_ENVIRONMENT
        ),
        "build_time_credentials": False,
        "existing_configuration_changed": False,
        "existing_containers_changed": False,
        "containers_restarted": 0,
        "image_built": False,
        "service_started": False,
        "backend_connectivity_verified": False,
        "started_at": started.isoformat(),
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

    print("\n===== CULTURELINK COMPOSE SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("COMPOSE_FILES:", len(files))
    print("CONFIGURED_SERVICES: 19")
    print("EXISTING_RUNTIME_SERVICES: 18")
    print("NEW_SERVICE: culturelink")
    print("IMAGE:", service["image"])
    print("HOST_PORT: 127.0.0.1:18501")
    print("CONTAINER_PORT: 8501")
    print("MEMORY_LIMIT_MIB: 512")
    print("CPU_LIMIT: 1.0")
    print("RUNTIME_USER: 10001:10001")
    print("BACKEND_SERVICES: 4")
    print("BUILD_TIME_CREDENTIALS: False")
    print("EXISTING_CONFIG_CHANGED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("IMAGE_BUILT: False")
    print("SERVICE_STARTED: False")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-04")


if __name__ == "__main__":

    main()
