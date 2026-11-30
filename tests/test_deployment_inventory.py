import json
import re
import subprocess
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

COMPOSE_FILES = [
    "docker-compose.yml",
    "docker-compose.airflow.yml",
    "docker-compose.runner.yml",
    "docker-compose.ingestion.yml",
    "docker-compose.cdc.yml",
    "docker-compose.rag.yml",
    "docker-compose.auth.yml",
    "docker-compose.vector.yml"
]

REPORT_PATH = (
    ROOT / "docs/profiling/deployment_inventory.json"
)


def compose(*args):
    command = ["docker", "compose"]

    for filename in COMPOSE_FILES:
        command.extend(["-f", filename])

    command.extend(args)

    result = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    if result.returncode != 0:
        raise RuntimeError(
            "COMPOSE_CONFIGURATION_FAILED"
        )

    return result.stdout


def inspect_container(name):
    result = subprocess.run(
        ["docker", "inspect", name],
        capture_output=True,
        text=True,
        timeout=30
    )

    if result.returncode != 0:
        return None

    return json.loads(result.stdout)[0]


def env_keys(path):
    if not path.is_file():
        return set()

    keys = set()

    for line in path.read_text(
        encoding="utf-8"
    ).splitlines():

        match = re.match(
            r"^\s*(?:export\s+)?"
            r"([A-Za-z_][A-Za-z0-9_]*)\s*=",
            line
        )

        if match:
            keys.add(match.group(1))

    return keys


def main():
    print("===== DEPLOYMENT INVENTORY =====")

    for filename in COMPOSE_FILES:
        assert (ROOT / filename).is_file(), filename

    print("[PASS] TC01 All Compose files available")

    # 실제 컨테이너를 변경하지 않고 설정만 렌더링한다.

    compose("config", "--quiet")

    config = json.loads(
        compose("config", "--format", "json")
    )

    services = config.get("services", {})
    volumes = config.get("volumes", {})
    networks = config.get("networks", {})

    assert services

    print("[PASS] TC02 Combined Compose validation")
    print("PROJECT_NAME:", config.get("name"))
    print("SERVICE_COUNT:", len(services))
    print("VOLUME_COUNT:", len(volumes))
    print("NETWORK_COUNT:", len(networks))

    print("\n===== SERVICE INVENTORY =====")

    inventory = []
    container_names = []
    port_owners = defaultdict(list)
    missing_containers = []
    dependency_errors = []

    for name, service in sorted(services.items()):
        container_name = service.get(
            "container_name"
        )

        if container_name:
            container_names.append(container_name)

        info = (
            inspect_container(container_name)
            if container_name
            else None
        )

        state = (
            info["State"]["Status"]
            if info else "NOT_CREATED"
        )

        if info is None:
            missing_containers.append(name)

        dependencies = service.get(
            "depends_on", {}
        )

        for dependency in dependencies:
            if dependency not in services:
                dependency_errors.append(
                    [name, dependency]
                )

        ports = []

        for port in service.get("ports", []):
            if not isinstance(port, dict):
                continue

            published = port.get("published")

            if published is None:
                continue

            host_ip = port.get(
                "host_ip", "0.0.0.0"
            )

            protocol = port.get(
                "protocol", "tcp"
            )

            port_owners[
                (
                    host_ip,
                    str(published),
                    protocol
                )
            ].append(name)

            ports.append({
                "host_ip": host_ip,
                "published": str(published),
                "target": port.get("target"),
                "protocol": protocol
            })

        row = {
            "service": name,
            "container": container_name,
            "image": service.get("image"),
            "state": state,
            "depends_on": list(dependencies),
            "ports": ports,
            "memory_limit_bytes": service.get(
                "mem_limit"
            ),
            "has_healthcheck": bool(
                service.get("healthcheck")
            ),
            "environment_keys": sorted(
                service.get("environment", {})
            )
        }

        inventory.append(row)

        print(
            name,
            "| STATE:", state,
            "| PORTS:", len(ports),
            "| DEPENDS_ON:", len(dependencies)
        )

    assert len(container_names) == len(
        set(container_names)
    )

    print("[PASS] TC03 Container name uniqueness")

    assert not dependency_errors, dependency_errors

    print("[PASS] TC04 Service dependency references")

    conflicts = [
        {
            "binding": list(binding),
            "services": owners
        }
        for binding, owners in port_owners.items()
        if len(owners) > 1
    ]

    assert not conflicts, conflicts

    print("[PASS] TC05 Exact port binding uniqueness")

    print("\n===== PERSISTENT VOLUMES =====")

    volume_inventory = []

    for name, definition in sorted(volumes.items()):
        actual_name = definition.get(
            "name",
            f"cultureflow_{name}"
        )

        result = subprocess.run(
            [
                "docker", "volume",
                "inspect", actual_name
            ],
            capture_output=True,
            text=True,
            timeout=30
        )

        exists = result.returncode == 0

        volume_inventory.append({
            "logical_name": name,
            "actual_name": actual_name,
            "exists": exists
        })

        print(
            name,
            "| ACTUAL:", actual_name,
            "| EXISTS:", exists
        )

    print("[PASS] TC06 Persistent volume inspection")

    print("\n===== NETWORKS =====")

    network_inventory = []

    for name, definition in sorted(networks.items()):
        actual_name = definition.get(
            "name",
            f"cultureflow_{name}"
        )

        result = subprocess.run(
            [
                "docker", "network",
                "inspect", actual_name
            ],
            capture_output=True,
            text=True,
            timeout=30
        )

        exists = result.returncode == 0

        network_inventory.append({
            "logical_name": name,
            "actual_name": actual_name,
            "exists": exists,
            "external": definition.get(
                "external", False
            )
        })

        print(
            name,
            "| ACTUAL:", actual_name,
            "| EXISTS:", exists,
            "| EXTERNAL:",
            definition.get("external", False)
        )

    print("[PASS] TC07 Docker network inspection")

    print("\n===== ENVIRONMENT KEY AUDIT =====")

    actual_keys = env_keys(ROOT / ".env")

    example_keys = env_keys(
        ROOT / ".env.example"
    )

    missing_examples = sorted(
        actual_keys - example_keys
    )

    print("ENV_KEYS:", len(actual_keys))
    print("ENV_EXAMPLE_KEYS:", len(example_keys))
    print("MISSING_EXAMPLE_KEYS:", missing_examples)

    print("[PASS] TC08 Environment key audit")

    print("\n===== RESOURCE POLICY =====")

    unlimited = [
        row["service"]
        for row in inventory
        if not row["memory_limit_bytes"]
    ]

    no_healthcheck = [
        row["service"]
        for row in inventory
        if not row["has_healthcheck"]
    ]

    print(
        "SERVICES_WITHOUT_MEMORY_LIMIT:",
        unlimited
    )

    print(
        "SERVICES_WITHOUT_COMPOSE_HEALTHCHECK:",
        no_healthcheck
    )

    print(
        "MISSING_CONTAINERS:",
        missing_containers
    )

    print("[PASS] TC09 Resource policy inventory")

    report = {
        "task": "TASK-049-02",
        "status": "PASS",
        "compose_files": COMPOSE_FILES,
        "project_name": config.get("name"),
        "service_count": len(services),
        "volume_count": len(volumes),
        "network_count": len(networks),
        "services": inventory,
        "volumes": volume_inventory,
        "networks": network_inventory,
        "missing_containers": missing_containers,
        "port_conflicts": conflicts,
        "missing_env_example_keys": missing_examples,
        "services_without_memory_limit": unlimited,
        "services_without_compose_healthcheck":
            no_healthcheck,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT_PATH.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== DEPLOYMENT INVENTORY SUMMARY =====")
    print("TEST_CASES: 9")
    print("PASSED: 9")
    print("FAILED: 0")
    print("COMPOSE_FILES:", len(COMPOSE_FILES))
    print("SERVICES:", len(services))
    print("VOLUMES:", len(volumes))
    print("NETWORKS:", len(networks))
    print("PORT_CONFLICTS:", len(conflicts))
    print("MISSING_ENV_EXAMPLES:", len(missing_examples))
    print("REPORT:", REPORT_PATH)
    print("[SUCCESS] TASK-049-02")


if __name__ == "__main__":
    main()
