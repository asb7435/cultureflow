import os
import sys
import json
import importlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]

RAG_DIR = ROOT / "src/rag"

sys.path.insert(0, str(RAG_DIR))

from trino_retriever import TrinoRetriever

REPORT = (
    ROOT
    / "docs/profiling/service_runtime_configuration_report.json"
)

TRINO_KEYS = (
    "CULTUREFLOW_TRINO_HOST",
    "CULTUREFLOW_TRINO_PORT"
)


def connection_parameters(instance):

    values = vars(instance)

    assert "host" in values, (
        "TRINO_HOST_ATTRIBUTE_NOT_FOUND"
    )

    assert "port" in values, (
        "TRINO_PORT_ATTRIBUTE_NOT_FOUND"
    )

    return (
        values["host"],
        values["port"]
    )


def verify_parameters(
    expected,
    *args,
    **kwargs
):

    instance = TrinoRetriever(
        *args,
        **kwargs
    )

    actual = connection_parameters(instance)

    assert actual == expected, (
        "ENDPOINT_MISMATCH"
    )

    return instance


def main():

    print("===== SERVICE RUNTIME CONFIGURATION =====")

    # TC01: Backward-compatible host defaults.

    with patch.dict(os.environ, {}, clear=False):

        for key in TRINO_KEYS:

            os.environ.pop(key, None)

        verify_parameters(
            ("127.0.0.1", 18080)
        )

    print("[PASS] TC01 Host runtime defaults")

    # TC02: Container environment overrides.

    with patch.dict(os.environ, {
        "CULTUREFLOW_TRINO_HOST": "trino",
        "CULTUREFLOW_TRINO_PORT": "8080"
    }):

        verify_parameters(
            ("trino", 8080)
        )

    print("[PASS] TC02 Container runtime configuration")

    # TC03: Explicit arguments take precedence.

    with patch.dict(os.environ, {
        "CULTUREFLOW_TRINO_HOST": "trino",
        "CULTUREFLOW_TRINO_PORT": "8080"
    }):

        verify_parameters(
            ("127.0.0.1", 18080),
            host="127.0.0.1",
            port=18080
        )

    print("[PASS] TC03 Explicit endpoint precedence")

    # TC04: Partial argument override.

    with patch.dict(os.environ, {
        "CULTUREFLOW_TRINO_HOST": "trino",
        "CULTUREFLOW_TRINO_PORT": "8080"
    }):

        verify_parameters(
            ("trino", 18080),
            port=18080
        )

    print("[PASS] TC04 Partial endpoint override")

    # TC05: Invalid host protection.

    try:

        TrinoRetriever(host="")

    except ValueError:

        pass

    else:

        raise AssertionError(
            "INVALID_HOST_ACCEPTED"
        )

    print("[PASS] TC05 Invalid host protection")

    # TC06: Invalid port protection.

    for port in (
        0,
        -1,
        65536,
        "invalid",
        True
    ):

        try:

            TrinoRetriever(port=port)

        except (
            ValueError,
            TypeError
        ):

            pass

        else:

            raise AssertionError(
                "INVALID_PORT_ACCEPTED"
            )

    print("[PASS] TC06 Invalid port protection")

    # TC07: Existing host-based Trino connection.

    from feature_repository import FeatureRepository

    repository = FeatureRepository(
        retriever=TrinoRetriever(
            host="127.0.0.1",
            port=18080
        )
    )

    rows = repository.execute(
        "SELECT 1 AS health_check"
    )

    assert rows[0]["health_check"] == 1

    print("[PASS] TC07 Actual Trino host connection")

    # TC08: FeatureRepository default constructor
    # inherits environment configuration.

    with patch.dict(os.environ, {
        "CULTUREFLOW_TRINO_HOST": "trino",
        "CULTUREFLOW_TRINO_PORT": "8080"
    }):

        repository = FeatureRepository()

        retrievers = [
            value
            for value in vars(repository).values()
            if isinstance(
                value,
                TrinoRetriever
            )
        ]

        assert len(retrievers) == 1

        assert connection_parameters(
            retrievers[0]
        ) == ("trino", 8080)

    print("[PASS] TC08 Feature repository propagation")

    # TC09: Existing modules remain importable.

    modules = [
        "trino_retriever",
        "qdrant_retriever",
        "hybrid_retriever",
        "feature_repository",
        "personalized_ranker",
        "rag_chain",
        "mysql_client",
        "auth_service",
        "secure_auth_service",
        "chat_repository",
        "image_repository",
        "image_components"
    ]

    for module in modules:

        importlib.import_module(module)

    print("[PASS] TC09 Application module imports")

    # TC10: Verify shared RAG endpoint environment
    # in a fresh Python process.

    environment = os.environ.copy()

    environment.update({
        "PYTHONPATH": str(RAG_DIR),
        "CULTUREFLOW_TRINO_HOST": "trino",
        "CULTUREFLOW_TRINO_PORT": "8080",
        "CULTUREFLOW_QDRANT_URL":
            "http://qdrant:6333",
        "CULTUREFLOW_OLLAMA_URL":
            "http://ollama:11434",
        "CULTURELINK_MYSQL_HOST": "mysql",
        "CULTURELINK_MYSQL_PORT": "3306"
    })

    code = """
import index_gold_events

assert index_gold_events.QDRANT_URL == (
    "http://qdrant:6333"
)

assert index_gold_events.OLLAMA_URL == (
    "http://ollama:11434"
)

from trino_retriever import TrinoRetriever

instance = TrinoRetriever()

assert instance.host == "trino"
assert instance.port == 8080

print("RUNTIME_ENVIRONMENT_OK")
"""

    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=60
    )

    assert result.returncode == 0, (
        "RAG_ENVIRONMENT_PROPAGATION_FAILED"
    )

    assert (
        "RUNTIME_ENVIRONMENT_OK"
        in result.stdout
    )

    print("[PASS] TC10 Fresh-process RAG configuration")

    # TC11: All source modules remain syntactically valid.

    modules = sorted(
        RAG_DIR.rglob("*.py")
    )

    for path in modules:

        compile(
            path.read_text(encoding="utf-8"),
            str(path),
            "exec"
        )

    print("[PASS] TC11 RAG syntax regression")

    # TC12: Execute existing retrieval tests.

    regression_files = [
        "test_trino_retriever.py",
        "test_qdrant_retriever.py",
        "test_hybrid_retriever.py"
    ]

    regression_count = 0

    for filename in regression_files:

        path = ROOT / "tests" / filename

        assert path.is_file(), filename

        result = subprocess.run(
            [sys.executable, "-u", str(path)],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=180
        )

        log = (
            ROOT
            / "docs/profiling"
            / f"runtime_regression_{path.stem}.txt"
        )

        log.write_text(
            result.stdout + result.stderr,
            encoding="utf-8"
        )

        assert result.returncode == 0, (
            "REGRESSION_FAILED: " + filename
        )

        regression_count += 1

        print(
            "[PASS] REGRESSION:",
            filename
        )

    print("[PASS] TC12 Retrieval regression suite")

    report = {
        "task": "TASK-052-02",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "host_defaults_preserved": True,
        "container_environment_supported": True,
        "explicit_argument_precedence": True,
        "invalid_endpoint_validation": True,
        "host_trino_query_verified": True,
        "feature_repository_propagation": True,
        "fresh_process_configuration_verified": True,
        "regression_files_passed": regression_count,
        "container_connectivity_verified": False,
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

    print("\n===== RUNTIME CONFIGURATION SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("HOST_DEFAULTS: PASS")
    print("CONTAINER_ENVIRONMENT: PASS")
    print("EXPLICIT_ARGUMENT_PRECEDENCE: PASS")
    print("TRINO_HOST_QUERY: PASS")
    print("FEATURE_REPOSITORY: PASS")
    print("RAG_CONFIGURATION: PASS")
    print("REGRESSION_FILES:", regression_count)
    print("CONTAINER_CONNECTIVITY_TESTED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)

    print("[SUCCESS] TASK-052-02")


if __name__ == "__main__":

    main()
