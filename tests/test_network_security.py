import sys
import json
import subprocess
import ipaddress

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/maintenance")
)

import migrate_catalog_volume as deployment

REPORT = (
    ROOT / "docs/profiling/network_security_report.json"
)

NETWORK = "cultureflow_cultureflow-network"

EXPECTED_PORTS = {
    "minio": {
        ("127.0.0.1", 19000, 9000, "tcp"),
        ("127.0.0.1", 19001, 9001, "tcp")
    },
    "iceberg-rest": {
        ("127.0.0.1", 18181, 8181, "tcp")
    },
    "trino": {
        ("127.0.0.1", 18080, 8080, "tcp")
    },
    "airflow-api-server": {
        ("127.0.0.1", 18081, 8080, "tcp")
    },
    "debezium": {
        ("127.0.0.1", 18083, 8083, "tcp")
    },
    "qdrant": {
        ("127.0.0.1", 16333, 6333, "tcp"),
        ("127.0.0.1", 16334, 6334, "tcp")
    },
    "ollama": {
        ("127.0.0.1", 11435, 11434, "tcp")
    },
    "mysql-proxy": {
        ("127.0.0.1", 13306, 3306, "tcp")
    }
}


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


def loopback(address):

    try:
        return ipaddress.ip_address(
            address
        ).is_loopback

    except ValueError:
        return False


def configured_ports(service):

    result = set()

    for port in service.get("ports", []):

        assert isinstance(port, dict)

        if port.get("published") is None:
            continue

        result.add((
            port.get("host_ip", "0.0.0.0"),
            int(port["published"]),
            int(port["target"]),
            port.get("protocol", "tcp")
        ))

    return result


def runtime_ports(info):

    result = set()

    ports = (
        info["NetworkSettings"].get("Ports")
        or {}
    )

    for container_port, bindings in ports.items():

        if not bindings:
            continue

        target, protocol = container_port.split("/")

        for binding in bindings:

            result.add((
                binding["HostIp"],
                int(binding["HostPort"]),
                int(target),
                protocol
            ))

    return result


def serialize_ports(ports):

    return [
        {
            "host_ip": address,
            "host_port": published,
            "container_port": target,
            "protocol": protocol
        }

        for address, published, target, protocol
        in sorted(ports)
    ]


def main():

    print("===== NETWORK SECURITY AUDIT =====")

    # TC01: Combined Compose configuration.

    config = deployment.verify_compose()

    services = config["services"]

    assert len(services) == 18

    print("[PASS] TC01 Combined Compose configuration")

    # TC02: Network configuration.

    networks = config["networks"]

    assert len(networks) == 1

    assert networks[
        "cultureflow-network"
    ]["name"] == NETWORK

    print("[PASS] TC02 Shared network configuration")

    # TC03: Declared port allowlist.

    declared = {}

    for name, service in services.items():

        ports = configured_ports(service)

        expected = EXPECTED_PORTS.get(
            name, set()
        )

        assert ports == expected, (
            "CONFIGURED_PORT_MISMATCH", name
        )

        declared[name] = ports

    print("[PASS] TC03 Configured port allowlist")

    # TC04: Loopback binding policy.

    for name, ports in declared.items():

        assert all(
            loopback(address)
            for address, _, _, _ in ports
        ), (
            "NON_LOOPBACK_CONFIG", name
        )

    print("[PASS] TC04 Configured loopback bindings")

    # TC05: Actual container inventory.

    ids = run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow"
    ).splitlines()

    assert ids

    containers = json.loads(
        run("docker", "inspect", *ids)
    )

    by_service = {}

    for info in containers:

        labels = (
            info["Config"].get("Labels")
            or {}
        )

        name = labels.get(
            "com.docker.compose.service"
        )

        assert name in services, (
            "UNEXPECTED_SERVICE", name
        )

        assert name not in by_service, (
            "DUPLICATE_SERVICE", name
        )

        by_service[name] = info

    assert set(by_service) == set(services)

    print("[PASS] TC05 All 18 runtime services")

    # TC06: Runtime port reconciliation.

    actual = {}

    for name, info in sorted(by_service.items()):

        ports = runtime_ports(info)

        assert ports == declared[name], (
            "RUNTIME_PORT_MISMATCH", name
        )

        actual[name] = ports

        for address, published, target, protocol in sorted(ports):

            print(
                "BINDING:", name,
                "| HOST:", f"{address}:{published}",
                "| TARGET:", f"{target}/{protocol}"
            )

    print("[PASS] TC06 Runtime port reconciliation")

    # TC07: No unexpected externally published ports.

    assert all(
        loopback(address)
        for ports in actual.values()
        for address, _, _, _ in ports
    )

    print("[PASS] TC07 Runtime loopback policy")

    # TC08: Docker network membership.

    network = json.loads(
        run(
            "docker", "network",
            "inspect", NETWORK
        )
    )[0]

    assert network["Driver"] == "bridge"

    endpoints = network.get(
        "Containers", {}
    )

    running_ids = {
        info["Id"]
        for info in containers
        if info["State"]["Running"]
    }

    assert set(endpoints) == running_ids

    for name, info in by_service.items():

        if name == "airflow-init":

            assert info["State"]["Status"] == "exited"
            assert info["State"]["ExitCode"] == 0

            continue

        assert info["State"]["Running"], name

        attached = (
            info["NetworkSettings"]["Networks"]
        )

        assert set(attached) == {NETWORK}, (
            "UNEXPECTED_NETWORK", name
        )

    print("[PASS] TC08 Runtime network membership")

    # TC09: Host networking and privileged mode.

    for name, info in by_service.items():

        host = info["HostConfig"]

        assert host.get(
            "NetworkMode"
        ) != "host", name

        assert not host.get(
            "Privileged", False
        ), name

    print("[PASS] TC09 No host network or privileged mode")

    # TC10: Docker socket exposure.

    for name, info in by_service.items():

        for mount in info.get("Mounts", []):

            source = mount.get("Source", "")
            destination = mount.get("Destination", "")

            assert not source.endswith(
                "docker.sock"
            ), name

            assert not destination.endswith(
                "docker.sock"
            ), name

    print("[PASS] TC10 No direct Docker socket mounts")

    # TC11: Internal service isolation
    # from direct host port publishing.

    internal_services = (
        set(services) - set(EXPECTED_PORTS)
    )

    for name in sorted(internal_services):

        assert not actual[name], name

    print("[PASS] TC11 Internal services not published")

    # TC12: Security policy regression controls.

    assert loopback("127.0.0.1")
    assert loopback("::1")

    assert not loopback("0.0.0.0")
    assert not loopback("::")
    assert not loopback("192.168.1.10")
    assert not loopback("invalid")

    print("[PASS] TC12 Binding policy regression")

    published_count = sum(
        len(ports)
        for ports in actual.values()
    )

    assert published_count == 10

    report = {
        "task": "TASK-051-03",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "services": len(services),
        "running_containers": len(running_ids),
        "network": NETWORK,
        "network_driver": network["Driver"],
        "network_internal_flag": network["Internal"],
        "network_members": len(endpoints),
        "published_ports": published_count,
        "loopback_ports": published_count,
        "non_loopback_ports": 0,
        "internal_services": sorted(internal_services),
        "port_inventory": {
            name: serialize_ports(ports)
            for name, ports in actual.items()
        },
        "privileged_containers": 0,
        "host_network_containers": 0,
        "docker_socket_mounts": 0,
        "windows_firewall_verified": False,
        "external_reachability_tested": False,
        "containers_restarted": 0,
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

    print("\n===== NETWORK SECURITY SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("SERVICES:", len(services))
    print("RUNNING_CONTAINERS:", len(running_ids))
    print("NETWORK_MEMBERS:", len(endpoints))
    print("PUBLISHED_PORTS:", published_count)
    print("LOOPBACK_PORTS:", published_count)
    print("NON_LOOPBACK_PORTS: 0")
    print("INTERNAL_ONLY_SERVICES:", len(internal_services))
    print("PRIVILEGED_CONTAINERS: 0")
    print("HOST_NETWORK_CONTAINERS: 0")
    print("DOCKER_SOCKET_MOUNTS: 0")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-051-03")


if __name__ == "__main__":
    main()
