import ast
import json
import sys
import tomllib
import hashlib
import importlib.metadata

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

IMAGE_DIR = ROOT / "docker/culturelink"

DOCKERFILE = IMAGE_DIR / "Dockerfile"
IGNORE = IMAGE_DIR / "Dockerfile.dockerignore"
CONFIG = IMAGE_DIR / "config.toml"
REQUIREMENTS = IMAGE_DIR / "requirements.txt"

REPORT = (
    ROOT
    / "docs/profiling/culturelink_image_configuration_report.json"
)


def checksum(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def read_requirements(path):

    result = {}

    for line in path.read_text(
        encoding="utf-8"
    ).splitlines():

        line = line.strip()

        if not line or line.startswith("#"):
            continue

        name, separator, version = line.partition("==")

        assert separator, "UNPINNED_DEPENDENCY"

        name = name.lower()

        assert name not in result

        result[name] = version

    return result


def main():

    print("===== CULTURELINK IMAGE CONFIGURATION =====")

    # TC01: Required build files.

    for path in (
        DOCKERFILE,
        IGNORE,
        CONFIG,
        REQUIREMENTS
    ):

        assert path.is_file(), path.name

    print("[PASS] TC01 Build file inventory")

    # TC02: Python base image.

    dockerfile = DOCKERFILE.read_text(
        encoding="utf-8"
    )

    assert dockerfile.startswith(
        "FROM python:3.12-slim"
    )

    print("[PASS] TC02 Python base image")

    # TC03: Non-root runtime.

    assert "USER 10001:10001" in dockerfile

    assert "--uid 10001" in dockerfile
    assert "--gid 10001" in dockerfile

    print("[PASS] TC03 Non-root runtime configuration")

    # TC04: Dependency manifest coverage.

    original = read_requirements(
        ROOT / "requirements-rag.txt"
    )

    dependencies = read_requirements(
        REQUIREMENTS
    )

    assert all(
        dependencies.get(name) == version
        for name, version in original.items()
    )

    assert {
        "pillow",
        "python-dotenv"
    } <= set(dependencies)

    print("[PASS] TC04 Application dependency coverage")

    # TC05: Installed dependency compatibility.

    for name, version in sorted(
        dependencies.items()
    ):

        installed = importlib.metadata.version(name)

        assert installed == version, name

        print(
            "DEPENDENCY:", name,
            "| VERSION:", version
        )

    print("[PASS] TC05 Dependency version compatibility")

    # TC06: Restricted build context policy.

    rules = [
        line.strip()
        for line in IGNORE.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]

    assert rules[0] == "**"

    assert "!src/rag/**" in rules
    assert "!assets/**" in rules

    assert "**/.env" in rules
    assert "**/.env.*" in rules
    assert "**/secrets/" in rules
    assert "**/backups/" in rules

    assert "COPY . " not in dockerfile
    assert "ADD . " not in dockerfile

    print("[PASS] TC06 Build context exclusion policy")

    # TC07: Application source syntax.

    modules = sorted(
        (ROOT / "src/rag").rglob("*.py")
    )

    assert modules

    for path in modules:

        ast.parse(
            path.read_text(encoding="utf-8")
        )

    assert (
        ROOT / "src/rag/streamlit_app.py"
    ).is_file()

    print("[PASS] TC07 Application source syntax")

    # TC08: Container-specific Streamlit configuration.

    with CONFIG.open("rb") as file:

        config = tomllib.load(file)

    server = config["server"]

    assert server["address"] == "0.0.0.0"
    assert server["port"] == 8501
    assert server["headless"] is True

    assert server["enableCORS"] is True

    assert server[
        "enableXsrfProtection"
    ] is True

    assert server["fileWatcherType"] == "none"

    print("[PASS] TC08 Streamlit container configuration")

    # TC09: Application launcher.

    assert (
        'ENTRYPOINT ["python", "-m", '
        '"streamlit", "run"]'
        in dockerfile
    )

    assert (
        'CMD ["src/rag/streamlit_app.py"]'
        in dockerfile
    )

    assert "EXPOSE 8501" in dockerfile

    print("[PASS] TC09 Application launcher")

    # TC10: Health check configuration.

    assert "HEALTHCHECK" in dockerfile

    assert (
        "http://127.0.0.1:8501/_stcore/health"
        in dockerfile
    )

    assert "--timeout=5s" in dockerfile

    print("[PASS] TC10 Container health configuration")

    # TC11: No credential injection at build time.

    forbidden = [
        "SEOUL_API_KEY",
        "MINIO_ROOT_PASSWORD",
        "CDC_MYSQL_ROOT_PASSWORD",
        "CDC_MYSQL_APP_PASSWORD",
        "AIRFLOW_FERNET_KEY",
        "RUNNER_TOKEN"
    ]

    for key in forbidden:

        assert key not in dockerfile, key

    assert "COPY .env" not in dockerfile

    print("[PASS] TC11 No build-time credential injection")

    # TC12: Previous runtime configuration evidence.

    runtime = json.loads(
        (
            ROOT
            / "docs/profiling/service_runtime_configuration_report.json"
        ).read_text(encoding="utf-8")
    )

    assert runtime["status"] == "PASS"

    assert runtime[
        "container_environment_supported"
    ] is True

    assert runtime[
        "host_defaults_preserved"
    ] is True

    print("[PASS] TC12 Runtime configuration evidence")

    report = {
        "task": "TASK-052-03",
        "status": "PASS",
        "scope": "STATIC_IMAGE_CONFIGURATION",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "base_image": "python:3.12-slim",
        "runtime_uid": 10001,
        "runtime_gid": 10001,
        "container_port": 8501,
        "python_modules": len(modules),
        "dependencies": dependencies,
        "dependency_count": len(dependencies),
        "build_context_policy": "ALLOWLIST",
        "healthcheck_configured": True,
        "build_time_credentials": False,
        "image_built": False,
        "runtime_verified": False,
        "containers_restarted": 0,
        "file_checksums": {
            path.name: checksum(path)
            for path in (
                DOCKERFILE,
                IGNORE,
                CONFIG,
                REQUIREMENTS
            )
        },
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

    print("\n===== IMAGE CONFIGURATION SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("BASE_IMAGE: python:3.12-slim")
    print("RUNTIME_USER: 10001:10001")
    print("DEPENDENCIES:", len(dependencies))
    print("PYTHON_MODULES:", len(modules))
    print("CONTAINER_PORT: 8501")
    print("HEALTHCHECK_CONFIGURED: True")
    print("BUILD_CONTEXT_POLICY: ALLOWLIST")
    print("BUILD_TIME_CREDENTIALS: False")
    print("IMAGE_BUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-03")


if __name__ == "__main__":
    main()
