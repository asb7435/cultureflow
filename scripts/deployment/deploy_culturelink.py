import os
import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "tests"))

from test_culturelink_compose import (
    BASE_FILES,
    SERVICE_FILE,
    inspect_runtime,
    get_config
)

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR
    / "culturelink_deployment_report.json"
)

BUILD_LOG = (
    REPORT_DIR
    / "culturelink_image_build.txt"
)

FILES = BASE_FILES + [SERVICE_FILE]

IMAGE = "cultureflow/culturelink:1.0.0"

CONTAINER = "cultureflow-culturelink"

NETWORK = "cultureflow_cultureflow-network"

URL = "http://127.0.0.1:18501"

MIB = 1024 ** 2

SESSION = requests.Session()
SESSION.trust_env = False


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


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
            + " ".join(args[:3])
        )

    return result.stdout.strip()


def compose_command(*args):

    command = [
        "docker", "compose",
        "--project-name", "cultureflow"
    ]

    for filename in FILES:

        command.extend(
            ["-f", filename]
        )

    command.extend(args)

    return command


def compose(*args, timeout=120):

    return run(
        *compose_command(*args),
        timeout=timeout
    )


def inspect_container(name):

    return json.loads(
        run(
            "docker", "inspect", name
        )
    )[0]


def inspect_image():

    return json.loads(
        run(
            "docker", "image", "inspect",
            IMAGE
        )
    )[0]


def load_report(filename):

    data = json.loads(
        (REPORT_DIR / filename).read_text(
            encoding="utf-8"
        )
    )

    assert data["status"] == "PASS"

    return data


def write_report(data):

    temporary = REPORT.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)


def host_available_memory():

    for line in Path(
        "/proc/meminfo"
    ).read_text().splitlines():

        if line.startswith("MemAvailable:"):

            return (
                int(line.split()[1]) / 1024
            )

    raise RuntimeError(
        "HOST_MEMORY_UNAVAILABLE"
    )


def build_image():

    print(
        "IMAGE_BUILD_STARTED:",
        timestamp(),
        flush=True
    )

    started = time.monotonic()

    with BUILD_LOG.open(
        "w",
        encoding="utf-8"
    ) as log:

        result = subprocess.run(
            compose_command(
                "build",
                "culturelink"
            ),
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=1800
        )

    if result.returncode != 0:

        raise RuntimeError(
            "IMAGE_BUILD_FAILED"
        )

    image = inspect_image()

    duration = round(
        time.monotonic() - started,
        3
    )

    print(
        "IMAGE_ID:",
        image["Id"]
    )

    print(
        "IMAGE_SIZE_MIB:",
        round(image["Size"] / MIB, 2)
    )

    print(
        "BUILD_DURATION_SECONDS:",
        duration
    )

    return image, duration


def verify_image_files():

    code = r'''
import os
import sys
import json
import importlib.metadata

from pathlib import Path

root = Path("/app")

assert os.getuid() == 10001
assert os.getgid() == 10001

assert sys.version_info[:2] == (3, 12)

required = [
    "/app/src/rag/streamlit_app.py",
    "/app/src/rag/rag_chain.py",
    "/app/src/rag/mysql_client.py",
    "/app/.streamlit/config.toml",
    "/app/assets/style.css"
]

for filename in required:

    assert Path(filename).is_file(), (
        "REQUIRED_FILE_MISSING"
    )

for name in (
    ".env",
    "data",
    "docs",
    ".git",
    ".venv",
    "airflow"
):

    assert not (root / name).exists()

secret_names = {
    ".env",
    "runner_token"
}

for path in root.rglob("*"):

    assert path.name not in secret_names

    assert not path.name.startswith(".env.")

    assert path.suffix not in {
        ".pem",
        ".key",
        ".sqlite",
        ".db"
    }

packages = [
    "streamlit",
    "trino",
    "requests",
    "langchain-core",
    "langchain-ollama",
    "ollama",
    "pydantic",
    "pymysql",
    "argon2-cffi",
    "cryptography",
    "pillow",
    "python-dotenv"
]

versions = {
    package: importlib.metadata.version(package)
    for package in packages
}

print(
    json.dumps({
        "uid": os.getuid(),
        "gid": os.getgid(),
        "python_version": sys.version.split()[0],
        "packages": versions,
        "required_files": len(required),
        "sensitive_paths_found": 0
    })
)
'''

    output = run(
        "docker", "run",
        "--rm",
        "--network", "none",
        "--memory", "512m",
        "--cpus", "1",
        "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges",
        "--entrypoint", "python",
        IMAGE,
        "-c", code,
        timeout=120
    )

    return json.loads(output)


def verify_image_environment(image):

    environment = {}

    for entry in (
        image["Config"].get("Env")
        or []
    ):

        key, _, value = entry.partition("=")

        environment[key] = value

    forbidden = {
        "SEOUL_API_KEY",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "CDC_MYSQL_ROOT_PASSWORD",
        "CDC_MYSQL_APP_PASSWORD",
        "CDC_MYSQL_DEBEZIUM_PASSWORD",
        "AIRFLOW_DB_PASSWORD",
        "AIRFLOW_FERNET_KEY",
        "AIRFLOW_API_SECRET",
        "AIRFLOW_JWT_SECRET",
        "RUNNER_TOKEN"
    }

    assert not (
        set(environment) & forbidden
    )

    assert (
        image["Config"]["User"]
        == "10001:10001"
    )

    assert image["Config"].get(
        "Healthcheck"
    )

    return {
        "image_secret_env_keys": 0,
        "non_root_configured": True,
        "healthcheck_configured": True
    }


def wait_healthy(timeout=180):

    deadline = (
        time.monotonic() + timeout
    )

    while time.monotonic() < deadline:

        info = inspect_container(
            CONTAINER
        )

        state = info["State"]

        if state["OOMKilled"]:

            raise RuntimeError(
                "CULTURELINK_OOM"
            )

        if state["Status"] in {
            "dead", "exited"
        }:

            raise RuntimeError(
                "CULTURELINK_EXITED"
            )

        health = state.get(
            "Health", {}
        ).get("Status")

        if (
            state["Running"]
            and health == "healthy"
        ):

            return info

        time.sleep(3)

    raise TimeoutError(
        "CULTURELINK_HEALTH_TIMEOUT"
    )


def verify_runtime(info):

    host = info["HostConfig"]

    config = info["Config"]

    assert info["State"]["Running"]

    assert not info["State"]["OOMKilled"]

    assert config["User"] == (
        "10001:10001"
    )

    assert host["Memory"] == 512 * MIB

    assert host["NanoCpus"] == 1000000000

    assert host["Privileged"] is False

    assert "ALL" in host["CapDrop"]

    assert any(
        item.startswith(
            "no-new-privileges"
        )
        for item in host["SecurityOpt"]
    )

    networks = info[
        "NetworkSettings"
    ]["Networks"]

    assert set(networks) == {NETWORK}

    ports = info[
        "NetworkSettings"
    ]["Ports"]

    bindings = {
        (
            container_port,
            binding["HostIp"],
            binding["HostPort"]
        )
        for container_port, values
        in ports.items()
        if values
        for binding in values
    }

    assert bindings == {
        (
            "8501/tcp",
            "127.0.0.1",
            "18501"
        )
    }

    assert not info["Mounts"]

    return {
        "container_id": info["Id"],
        "memory_limit_mib": 512,
        "cpu_limit": 1.0,
        "runtime_user": config["User"],
        "network": NETWORK,
        "loopback_binding": True
    }


def verify_http():

    health = SESSION.get(
        URL + "/_stcore/health",
        timeout=15
    )

    assert health.status_code == 200

    assert health.text.strip().lower() == "ok"

    response = SESSION.get(
        URL,
        timeout=15
    )

    assert response.status_code == 200

    assert "html" in (
        response.headers.get(
            "Content-Type", ""
        ).lower()
    )

    return {
        "health_http_status": health.status_code,
        "application_http_status":
            response.status_code
    }


def verify_backend_connections():

    code = r'''
import os
import json

from urllib.parse import urlparse

import requests

from trino_retriever import TrinoRetriever
from feature_repository import FeatureRepository
from mysql_client import get_connection
from index_gold_events import QDRANT_URL, OLLAMA_URL

results = {}

def probe(name, function):

    try:

        details = function()

        results[name] = {
            "status": "PASS",
            **details
        }

    except Exception as error:

        results[name] = {
            "status": "FAIL",
            "error_type": type(error).__name__
        }


def check_trino():

    retriever = TrinoRetriever()

    assert retriever.host == "trino"
    assert retriever.port == 8080

    repository = FeatureRepository(
        retriever=retriever
    )

    rows = repository.execute(
        """
        SELECT COUNT(*) AS row_count
        FROM cultureflow.gold.event_recommendation
        """
    )

    count = int(rows[0]["row_count"])

    assert count > 0

    return {
        "gold_rows": count
    }


def check_qdrant():

    assert QDRANT_URL == "http://qdrant:6333"

    response = requests.get(
        QDRANT_URL
        + "/collections/cultureflow_events_v1",
        timeout=15
    )

    response.raise_for_status()

    result = response.json()["result"]

    assert result["status"] == "green"

    assert result["points_count"] > 0

    return {
        "points_count": result["points_count"]
    }


def check_ollama():

    assert OLLAMA_URL == "http://ollama:11434"

    response = requests.get(
        OLLAMA_URL + "/api/tags",
        timeout=15
    )

    response.raise_for_status()

    models = {
        item.get("name") or item.get("model")
        for item in response.json()["models"]
    }

    assert {
        "bge-m3:latest",
        "qwen2.5:1.5b"
    } <= models

    return {
        "required_models_available": True
    }


def check_mysql():

    assert (
        os.environ["CULTURELINK_MYSQL_HOST"]
        == "mysql"
    )

    assert (
        os.environ["CULTURELINK_MYSQL_PORT"]
        == "3306"
    )

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT 1 AS health_check"
            )

            assert (
                cursor.fetchone()["health_check"]
                == 1
            )

            cursor.execute(
                """
                SELECT COUNT(*) AS table_count
                FROM information_schema.tables
                WHERE table_schema = 'cultureflow_app'
                AND table_name IN (
                    'users',
                    'auth_accounts',
                    'conversations',
                    'chat_messages',
                    'favorites',
                    'user_events',
                    'auth_login_attempts'
                )
                """
            )

            count = int(
                cursor.fetchone()["table_count"]
            )

            assert count == 7

    finally:

        connection.close()

    return {
        "required_tables": count,
        "sql_verified": True
    }


probe("trino", check_trino)
probe("qdrant", check_qdrant)
probe("ollama", check_ollama)
probe("mysql", check_mysql)

print(
    json.dumps(results),
    flush=True
)
'''

    output = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code,
        timeout=120
    )

    result = json.loads(
        output.splitlines()[-1]
    )

    for name, details in sorted(
        result.items()
    ):

        print(
            "BACKEND:",
            name,
            "| STATUS:",
            details["status"],
            "| ERROR:",
            details.get("error_type", "")
        )

    assert set(result) == {
        "trino",
        "qdrant",
        "ollama",
        "mysql"
    }

    assert all(
        item["status"] == "PASS"
        for item in result.values()
    ), "BACKEND_CONNECTION_FAILED"

    return result


def main():

    started = time.monotonic()

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    print("===== CULTURELINK DEPLOYMENT =====")

    report = {
        "task": "TASK-052-05",
        "status": "RUNNING",
        "started_at": timestamp(),
        "image_built": False,
        "service_started": False,
        "completed_checks": []
    }

    write_report(report)

    def passed(number, message):

        report["completed_checks"].append(
            f"TC{number:02d}"
        )

        print(
            f"[PASS] TC{number:02d}",
            message,
            flush=True
        )

        write_report(report)

    try:

        load_report(
            "culturelink_compose_report.json"
        )

        load_report(
            "culturelink_image_configuration_report.json"
        )

        passed(
            1,
            "Deployment configuration evidence"
        )

        before = inspect_runtime()

        existing = {
            key: value
            for key, value in before.items()
            if key != "culturelink"
        }

        assert len(existing) == 18

        assert all(
            item["running"]
            for name, item in existing.items()
            if name != "airflow-init"
        )

        config = get_config(FILES)

        assert len(config["services"]) == 19

        passed(
            2,
            "Existing infrastructure readiness"
        )

        available = host_available_memory()

        print(
            "HOST_AVAILABLE_MIB:",
            round(available, 2)
        )

        assert available >= 2048, (
            "INSUFFICIENT_HOST_MEMORY"
        )

        passed(
            3,
            "Host resource readiness"
        )

        image, duration = build_image()

        report.update({
            "image_built": True,
            "image_id": image["Id"],
            "image_size_mib":
                round(image["Size"] / MIB, 2),
            "build_duration_seconds":
                duration
        })

        passed(
            4,
            "Docker image built"
        )

        files = verify_image_files()

        report["image_file_validation"] = files

        passed(
            5,
            "Image files and non-root execution"
        )

        manifest = (
            ROOT
            / "docker/culturelink/requirements.txt"
        )

        expected = {}

        for line in manifest.read_text(
            encoding="utf-8"
        ).splitlines():

            if (
                "==" in line
                and not line.lstrip().startswith("#")
            ):

                name, version = line.split("==", 1)

                expected[name.lower()] = version

        assert files["packages"] == expected

        passed(
            6,
            "Installed container dependencies"
        )

        report["image_security"] = (
            verify_image_environment(image)
        )

        passed(
            7,
            "Image credential exclusion"
        )

        compose(
            "up",
            "-d",
            "--no-deps",
            "--no-build",
            "--pull", "never",
            "culturelink",
            timeout=120
        )

        report["service_started"] = True

        passed(
            8,
            "CultureLink container started"
        )

        info = wait_healthy()

        assert info["Image"] == image["Id"]

        passed(
            9,
            "Container health check"
        )

        report["runtime"] = (
            verify_runtime(info)
        )

        passed(
            10,
            "Runtime security and resource limits"
        )

        report["http_validation"] = (
            verify_http()
        )

        passed(
            11,
            "Streamlit HTTP readiness"
        )

        report["backend_connections"] = (
            verify_backend_connections()
        )

        passed(
            12,
            "All four internal backend connections"
        )

        after = inspect_runtime()

        assert len(after) == 19

        assert {
            key: value
            for key, value in after.items()
            if key != "culturelink"
        } == existing

        assert after["culturelink"]["running"]

        passed(
            13,
            "Existing infrastructure unchanged"
        )

        current = inspect_container(
            CONTAINER
        )

        assert current["RestartCount"] == 0

        assert not current["State"]["OOMKilled"]

        assert (
            current["State"]["Health"]["Status"]
            == "healthy"
        )

        passed(
            14,
            "Final container stability"
        )

        report.update({
            "status": "PASS",
            "test_cases": 14,
            "passed": 14,
            "failed": 0,
            "runtime_services": 19,
            "existing_containers_changed": 0,
            "backend_connections_verified": 4,
            "full_rag_e2e_verified": False,
            "browser_ui_verified": False,
            "public_internet_exposed": False,
            "service_url": URL,
            "duration_seconds": round(
                time.monotonic() - started,
                3
            ),
            "checked_at": timestamp()
        })

        write_report(report)

        print("\n===== CULTURELINK DEPLOYMENT SUMMARY =====")

        print("TEST_CASES: 14")
        print("PASSED: 14")
        print("FAILED: 0")
        print("IMAGE_BUILT: True")

        print(
            "IMAGE_SIZE_MIB:",
            report["image_size_mib"]
        )

        print(
            "BUILD_DURATION_SECONDS:",
            report["build_duration_seconds"]
        )

        print("SERVICE_STARTED: True")
        print("CONTAINER_HEALTH: HEALTHY")
        print("RUNTIME_SERVICES: 19")
        print("NON_ROOT_USER: 10001:10001")
        print("MEMORY_LIMIT_MIB: 512")
        print("CPU_LIMIT: 1.0")
        print("DEPENDENCIES: 12")
        print("BACKEND_CONNECTIONS: 4/4")
        print("TRINO_CONNECTION: PASS")
        print("QDRANT_CONNECTION: PASS")
        print("OLLAMA_CONNECTION: PASS")
        print("MYSQL_CONNECTION: PASS")
        print("HTTP_STATUS: 200")
        print("OOM_KILLED: False")
        print("RESTART_COUNT: 0")
        print("EXISTING_CONTAINERS_CHANGED: 0")
        print("FULL_RAG_E2E_VERIFIED: False")
        print("SERVICE_URL:", URL)
        print("BUILD_LOG:", BUILD_LOG)
        print("REPORT:", REPORT)

        print("[SUCCESS] TASK-052-05")

    except BaseException as error:

        report.update({
            "status": "REVIEW_REQUIRED",
            "error_type": type(error).__name__,
            "failure_at": timestamp(),
            "passed": len(
                report["completed_checks"]
            )
        })

        write_report(report)

        print("\n===== DEPLOYMENT REVIEW REQUIRED =====")

        print(
            "COMPLETED_CHECKS:",
            report["completed_checks"]
        )

        print(
            "ERROR_TYPE:",
            type(error).__name__
        )

        print(
            "IMAGE_BUILT:",
            report["image_built"]
        )

        print(
            "SERVICE_STARTED:",
            report["service_started"]
        )

        print("AUTOMATIC_CLEANUP: False")
        print("BUILD_LOG:", BUILD_LOG)
        print("REPORT:", REPORT)

        raise SystemExit(1) from None


if __name__ == "__main__":

    main()
