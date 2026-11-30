import ast
import sys
import json
import socket
import subprocess
import importlib.metadata

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "scripts/maintenance"))
sys.path.insert(0, str(ROOT / "tests"))

import migrate_catalog_volume as deployment

from test_resource_profile import host_memory

REPORT = (
    ROOT
    / "docs/profiling/service_container_preflight_report.json"
)

RAG_DIR = ROOT / "src/rag"

APP = RAG_DIR / "streamlit_app.py"

REQUIREMENTS = ROOT / "requirements-rag.txt"

NETWORK = "cultureflow_cultureflow-network"

PLANNED_HOST_PORT = 18501

EXPECTED_DEPENDENCIES = {
    "streamlit",
    "trino",
    "requests",
    "langchain-core",
    "langchain-ollama",
    "ollama",
    "pydantic",
    "pymysql",
    "argon2-cffi",
    "cryptography"
}

TARGET_MODULES = [
    "streamlit_app.py",
    "trino_retriever.py",
    "qdrant_retriever.py",
    "hybrid_retriever.py",
    "rag_chain.py",
    "mysql_client.py",
    "index_gold_events.py",
    "feature_repository.py",
    "auth_service.py",
    "secure_auth_service.py",
    "chat_repository.py",
    "image_repository.py",
    "image_components.py"
]

EXPECTED_SERVICES = {
    "trino": 8080,
    "qdrant": 6333,
    "ollama": 11434,
    "mysql": 3306
}

ENDPOINT_MARKERS = (
    "127.0.0.1",
    "localhost",
    "18080",
    "16333",
    "11435",
    "13306"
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
        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:4])
        )

    return result.stdout.strip()


def scan_module(path):

    source = path.read_text(encoding="utf-8")

    tree = ast.parse(source)

    endpoints = []
    environment_keys = set()
    imports = set()

    for node in ast.walk(tree):

        if isinstance(node, ast.Constant):

            value = node.value

            if isinstance(value, str):

                if any(
                    marker in value
                    for marker in ENDPOINT_MARKERS
                ):

                    endpoints.append({
                        "line": node.lineno,
                        "markers": [
                            marker
                            for marker in ENDPOINT_MARKERS
                            if marker in value
                        ]
                    })

                if value.startswith((
                    "CULTUREFLOW_",
                    "CULTURELINK_",
                    "CDC_MYSQL_"
                )):

                    if value.isidentifier():
                        environment_keys.add(value)

            elif isinstance(value, int):

                if str(value) in ENDPOINT_MARKERS:

                    endpoints.append({
                        "line": node.lineno,
                        "markers": [str(value)]
                    })

        elif isinstance(node, ast.Import):

            imports.update(
                item.name
                for item in node.names
            )

        elif isinstance(node, ast.ImportFrom):

            if node.module:
                imports.add(node.module)

    return {
        "module": path.name,
        "endpoint_references": endpoints,
        "environment_keys": sorted(environment_keys),
        "imports": sorted(imports)
    }


def read_requirements():

    result = {}

    for line in REQUIREMENTS.read_text(
        encoding="utf-8"
    ).splitlines():

        line = line.strip()

        if not line or line.startswith("#"):
            continue

        name, separator, version = line.partition("==")

        if not separator:
            continue

        result[name.lower()] = version

    return result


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


def inspect_backend(service):

    ids = run(
        "docker", "ps", "-q",
        "--filter",
        "label=com.docker.compose.project=cultureflow",
        "--filter",
        f"label=com.docker.compose.service={service}"
    ).splitlines()

    assert len(ids) == 1, service

    info = json.loads(
        run("docker", "inspect", ids[0])
    )[0]

    assert info["State"]["Running"]

    attached = info["NetworkSettings"]["Networks"]

    assert NETWORK in attached

    aliases = attached[NETWORK].get("Aliases") or []

    assert service in aliases, service

    return {
        "service": service,
        "running": True,
        "network_alias_verified": True,
        "target_port": EXPECTED_SERVICES[service]
    }


def main():

    print("===== SERVICE CONTAINER PREFLIGHT =====")

    # TC01: Application source inventory.

    assert APP.is_file()

    for name in TARGET_MODULES:

        assert (RAG_DIR / name).is_file(), name

    print("[PASS] TC01 Application source inventory")

    # TC02: Python source syntax.

    modules = sorted(RAG_DIR.rglob("*.py"))

    assert modules

    for path in modules:

        ast.parse(
            path.read_text(encoding="utf-8")
        )

    print("[PASS] TC02 RAG module syntax")
    print("PYTHON_MODULES:", len(modules))

    # TC03: Dependency manifest.

    assert REQUIREMENTS.is_file()

    requirements = read_requirements()

    assert EXPECTED_DEPENDENCIES <= set(
        requirements
    )

    print("[PASS] TC03 Dependency manifest")

    # TC04: Installed dependency versions.

    dependencies = []

    for name, expected in sorted(
        requirements.items()
    ):

        installed = importlib.metadata.version(name)

        dependencies.append({
            "package": name,
            "required_version": expected,
            "installed_version": installed,
            "matches": installed == expected
        })

        print(
            "DEPENDENCY:", name,
            "| REQUIRED:", expected,
            "| INSTALLED:", installed
        )

    mismatches = [
        item["package"]
        for item in dependencies
        if not item["matches"]
    ]

    assert not mismatches, mismatches

    print("[PASS] TC04 Installed dependencies")

    # TC05: Connection configuration inventory.

    inventory = [
        scan_module(RAG_DIR / name)
        for name in TARGET_MODULES
    ]

    print("[PASS] TC05 Endpoint inventory")

    print("\n===== CONNECTION CONFIGURATION =====")

    for item in inventory:

        if not (
            item["endpoint_references"]
            or item["environment_keys"]
        ):
            continue

        print("MODULE:", item["module"])

        print(
            "  ENV_KEYS:",
            ", ".join(item["environment_keys"])
            or "NONE"
        )

        for ref in item["endpoint_references"]:

            print(
                "  ENDPOINT_REFERENCE:",
                "LINE=" + str(ref["line"]),
                "| MARKERS:",
                ",".join(ref["markers"])
            )

    # TC06: Environment template coverage.

    example = dotenv_values(
        ROOT / ".env.example",
        interpolate=False
    )

    required_environment = {
        "CULTUREFLOW_TRINO_HOST",
        "CULTUREFLOW_TRINO_PORT",
        "CULTUREFLOW_QDRANT_URL",
        "CULTUREFLOW_OLLAMA_URL",
        "CULTURELINK_MYSQL_HOST",
        "CULTURELINK_MYSQL_PORT",
        "CDC_MYSQL_APP_PASSWORD"
    }

    assert required_environment <= set(example)

    print("[PASS] TC06 Runtime environment template")

    # TC07: Existing backend network aliases.

    backends = [
        inspect_backend(service)
        for service in EXPECTED_SERVICES
    ]

    for backend in backends:

        print(
            "BACKEND:",
            backend["service"],
            "| ALIAS: PASS",
            "| PORT:", backend["target_port"]
        )

    print("[PASS] TC07 Backend network inventory")

    # TC08: Existing Compose configuration.

    config = deployment.verify_compose()

    assert len(config["services"]) == 18

    print("[PASS] TC08 Existing Compose configuration")

    # TC09: Proposed host port availability.

    available = port_available(
        PLANNED_HOST_PORT
    )

    print(
        "PLANNED_HOST_PORT:",
        PLANNED_HOST_PORT
    )

    print(
        "HOST_PORT_AVAILABLE:",
        available
    )

    print("[PASS] TC09 Host port inventory")

    # TC10: Streamlit configuration and assets.

    streamlit_config = (
        ROOT / ".streamlit/config.toml"
    )

    assert streamlit_config.is_file()

    assets = ROOT / "assets"

    asset_files = (
        sorted(
            str(path.relative_to(ROOT))
            for path in assets.rglob("*")
            if path.is_file()
        )
        if assets.exists()
        else []
    )

    print("ASSET_FILES:", len(asset_files))

    print("[PASS] TC10 Streamlit configuration")

    # TC11: Host memory inventory.

    memory = host_memory()

    available_memory = round(
        memory["available_mib"], 2
    )

    print(
        "HOST_AVAILABLE_MEMORY_MIB:",
        available_memory
    )

    print("[PASS] TC11 Host memory inventory")

    # TC12: Existing operational evidence.

    evidence = json.loads(
        (
            ROOT
            / "docs/profiling"
            / "security_operations_final_report.json"
        ).read_text(encoding="utf-8")
    )

    assert evidence["status"] == "PASS"

    assert evidence["healthy_services"] == 18

    print("[PASS] TC12 Operations readiness evidence")

    report = {
        "task": "TASK-052-01",
        "status": "PASS",
        "scope": "READ_ONLY_PREFLIGHT",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "python_version": sys.version.split()[0],
        "rag_python_modules": len(modules),
        "dependency_inventory": dependencies,
        "connection_inventory": inventory,
        "backend_inventory": backends,
        "existing_services": len(config["services"]),
        "planned_host_port": PLANNED_HOST_PORT,
        "host_port_available": available,
        "host_available_memory_mib":
            available_memory,
        "asset_files": asset_files,
        "planned_container_limit_mib": 512,
        "application_source_modified": False,
        "containers_restarted": 0,
        "container_connectivity_verified": False,
        "container_image_built": False,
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

    print("\n===== CONTAINER PREFLIGHT SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("PYTHON_VERSION:", report["python_version"])
    print("RAG_MODULES:", len(modules))
    print("DEPENDENCIES:", len(requirements))
    print("BACKEND_SERVICES:", len(backends))
    print("EXISTING_SERVICES: 18")
    print("PLANNED_SERVICES: 19")
    print("PLANNED_HOST_PORT:", PLANNED_HOST_PORT)
    print("HOST_PORT_AVAILABLE:", available)
    print("HOST_AVAILABLE_MEMORY_MIB:", available_memory)
    print("APPLICATION_SOURCE_MODIFIED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)

    print("[SUCCESS] TASK-052-01")


if __name__ == "__main__":
    main()
