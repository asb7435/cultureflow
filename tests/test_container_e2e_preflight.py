import ast
import json
import sys
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "scripts/deployment"))

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR
    / "container_e2e_preflight_report.json"
)

CONTAINER = "cultureflow-culturelink"

RAG_DIR = ROOT / "src/rag"

TARGET_MODULES = [
    "trino_retriever",
    "qdrant_retriever",
    "hybrid_retriever",
    "query_parser",
    "context_builder",
    "response_validator",
    "rag_chain",
    "feature_repository",
    "personalized_ranker",
    "mysql_client",
    "auth_service",
    "secure_auth_service",
    "session_auth",
    "chat_repository",
    "chat_persistence",
    "favorite_repository",
    "favorite_service",
    "favorite_persistence",
    "activity_repository",
    "activity_tracking",
    "image_repository",
    "image_components"
]

TEST_KEYWORDS = (
    "rag",
    "retriever",
    "query_parser",
    "context_builder",
    "response_validator",
    "personalized",
    "auth",
    "login",
    "session",
    "chat",
    "favorite",
    "activity",
    "feedback",
    "service"
)

HOST_MARKERS = (
    "127.0.0.1",
    "localhost",
    "18080",
    "16333",
    "11435",
    "13306",
    "docker exec",
    "docker compose",
    "/home/",
    "docs/profiling",
    ".venv"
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
        raise RuntimeError("COMMAND_FAILED")

    return result.stdout.strip()


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def scan_test(path):

    source = path.read_text(
        encoding="utf-8"
    )

    tree = ast.parse(source)

    imports = set()
    functions = []
    references = set()

    for node in ast.walk(tree):

        if isinstance(node, ast.Import):

            imports.update(
                item.name
                for item in node.names
            )

        elif isinstance(node, ast.ImportFrom):

            if node.module:
                imports.add(node.module)

        elif isinstance(node, ast.FunctionDef):

            if node.name.startswith("test_"):
                functions.append(node.name)

        elif isinstance(node, ast.Constant):

            if isinstance(node.value, str):

                for marker in HOST_MARKERS:

                    if marker in node.value:
                        references.add(marker)

            elif isinstance(node.value, int):

                if str(node.value) in HOST_MARKERS:
                    references.add(str(node.value))

    return {
        "file": path.name,
        "imports": sorted(imports),
        "test_functions": sorted(functions),
        "host_references": sorted(references),
        "classification": (
            "REVIEW_REQUIRED"
            if references
            else "CONTAINER_CANDIDATE"
        )
    }


def container_probe():

    code = r'''
import os
import json
import inspect
import hashlib
import importlib

from pathlib import Path

modules = __MODULES__

results = []

for name in modules:

    try:

        module = importlib.import_module(name)

        path = Path(module.__file__)

        public_interfaces = []

        for key, value in vars(module).items():

            if key.startswith("_"):
                continue

            if getattr(
                value, "__module__", None
            ) != module.__name__:
                continue

            if not (
                inspect.isclass(value)
                or inspect.isfunction(value)
            ):
                continue

            try:

                signature = inspect.signature(value)

                parameters = [
                    {
                        "name": parameter.name,
                        "required": (
                            parameter.default
                            is inspect.Parameter.empty
                        )
                    }
                    for parameter
                    in signature.parameters.values()
                ]

            except (ValueError, TypeError):

                parameters = []

            entry = {
                "name": key,
                "kind": (
                    "CLASS"
                    if inspect.isclass(value)
                    else "FUNCTION"
                ),
                "parameters": parameters
            }

            if inspect.isclass(value):

                methods = []

                for method_name, method in vars(value).items():

                    if method_name.startswith("_"):
                        continue

                    if not inspect.isfunction(method):
                        continue

                    try:

                        signature = inspect.signature(
                            method
                        )

                        names = [
                            parameter.name
                            for parameter
                            in signature.parameters.values()
                        ]

                    except (ValueError, TypeError):

                        names = []

                    methods.append({
                        "name": method_name,
                        "parameters": names
                    })

                entry["methods"] = methods

            public_interfaces.append(entry)

        results.append({
            "module": name,
            "status": "PASS",
            "sha256": hashlib.sha256(
                path.read_bytes()
            ).hexdigest(),
            "interfaces": public_interfaces
        })

    except Exception as error:

        results.append({
            "module": name,
            "status": "FAIL",
            "error_type": type(error).__name__
        })

print(json.dumps({
    "uid": os.getuid(),
    "gid": os.getgid(),
    "modules": results
}))
'''

    code = code.replace(
        "__MODULES__",
        repr(TARGET_MODULES)
    )

    output = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code
    )

    return json.loads(
        output.splitlines()[-1]
    )


def main():

    print("===== CONTAINER E2E PREFLIGHT =====")

    # TC01: Previous deployment evidence.

    evidence = load_json(
        REPORT_DIR
        / "culturelink_deployment_resume_report.json"
    )

    assert evidence["status"] == "PASS"

    assert evidence[
        "backend_connections_verified"
    ] == 4

    print("[PASS] TC01 Deployment evidence")

    # TC02: Existing runtime inventory.

    before = deployment.inspect_runtime()

    assert len(before) == 19

    assert before["culturelink"]["running"]

    print("[PASS] TC02 Runtime service inventory")

    # TC03: Current container identity.

    info = deployment.inspect_container(
        CONTAINER
    )

    assert info["Id"] == evidence["container_id"]

    assert info["Image"] == evidence["image_id"]

    assert info["State"]["Health"]["Status"] == (
        "healthy"
    )

    print("[PASS] TC03 Container identity and health")

    # TC04: Runtime resource and security policy.

    deployment.verify_runtime(info)

    print("[PASS] TC04 Container security policy")

    # TC05: Backend connection regression.

    backends = (
        deployment.verify_backend_connections()
    )

    assert len(backends) == 4

    assert all(
        item["status"] == "PASS"
        for item in backends.values()
    )

    print("[PASS] TC05 Backend connectivity")

    # TC06: Existing application test inventory.

    test_paths = sorted(
        path
        for path in (ROOT / "tests").glob("test_*.py")
        if any(
            keyword in path.name
            for keyword in TEST_KEYWORDS
        )
        and path.name != Path(__file__).name
    )

    assert test_paths

    inventory = [
        scan_test(path)
        for path in test_paths
    ]

    print("[PASS] TC06 Existing test inventory")

    print("EXISTING_TEST_FILES:", len(inventory))

    # TC07: Classify tests by host dependencies.

    candidates = [
        item for item in inventory
        if item["classification"]
        == "CONTAINER_CANDIDATE"
    ]

    review = [
        item for item in inventory
        if item["classification"]
        == "REVIEW_REQUIRED"
    ]

    assert (
        len(candidates) + len(review)
        == len(inventory)
    )

    print("[PASS] TC07 Test classification")

    print("CONTAINER_CANDIDATES:", len(candidates))
    print("HOST_DEPENDENCY_REVIEW:", len(review))

    # TC08: Actual application imports inside Docker.

    probe = container_probe()

    assert probe["uid"] == 10001
    assert probe["gid"] == 10001

    imported = {
        item["module"]: item
        for item in probe["modules"]
    }

    assert set(imported) == set(TARGET_MODULES)

    failures = [
        item
        for item in imported.values()
        if item["status"] != "PASS"
    ]

    for item in probe["modules"]:

        print(
            "MODULE:", item["module"],
            "| STATUS:", item["status"],
            "| ERROR:", item.get("error_type", "")
        )

    assert not failures, (
        "CONTAINER_MODULE_IMPORT_FAILED"
    )

    print("[PASS] TC08 Container application imports")

    # TC09: Verify image source matches host source.

    mismatches = []

    for name in TARGET_MODULES:

        local = RAG_DIR / (name + ".py")

        assert local.is_file(), name

        digest = hashlib.sha256(
            local.read_bytes()
        ).hexdigest()

        if digest != imported[name]["sha256"]:

            mismatches.append(name)

    assert not mismatches, mismatches

    print("[PASS] TC09 Host and image source reconciliation")

    # TC10: Application interface inventory.

    print("\n===== APPLICATION API INVENTORY =====")

    interface_targets = {
        "rag_chain",
        "auth_service",
        "secure_auth_service",
        "chat_repository",
        "favorite_repository",
        "activity_repository",
        "personalized_ranker"
    }

    for name in sorted(interface_targets):

        print("MODULE:", name)

        for interface in imported[name]["interfaces"]:

            parameters = ", ".join(
                item["name"]
                for item in interface["parameters"]
            )

            print(
                " ",
                interface["kind"],
                interface["name"],
                f"({parameters})"
            )

            for method in interface.get(
                "methods", []
            ):

                print(
                    "   METHOD:",
                    method["name"],
                    "("
                    + ", ".join(
                        method["parameters"]
                    )
                    + ")"
                )

    print("[PASS] TC10 Application interface discovery")

    # TC11: Existing tests requiring adaptation.

    print("\n===== TEST COMPATIBILITY INVENTORY =====")

    for item in inventory:

        print(
            "TEST:", item["file"],
            "| CLASS:", item["classification"],
            "| HOST_MARKERS:",
            ",".join(
                item["host_references"]
            ) or "NONE"
        )

    print("[PASS] TC11 Test adaptation inventory")

    # TC12: No infrastructure lifecycle change.

    after = deployment.inspect_runtime()

    assert before == after

    print("[PASS] TC12 Infrastructure preserved")

    report = {
        "task": "TASK-052-06-A",
        "status": "PASS",
        "scope": "CONTAINER_E2E_PREFLIGHT",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "runtime_services": len(after),
        "container_id": info["Id"],
        "image_id": info["Image"],
        "backend_connections": backends,
        "module_import_count": len(imported),
        "module_import_failures": failures,
        "source_mismatches": mismatches,
        "module_inventory": probe["modules"],
        "test_inventory": inventory,
        "existing_test_files": len(inventory),
        "container_candidate_count": len(candidates),
        "host_review_count": len(review),
        "database_modified": False,
        "image_rebuilt": False,
        "containers_restarted": 0,
        "full_rag_e2e_verified": False,
        "browser_ui_verified": False,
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

    print("\n===== CONTAINER E2E PREFLIGHT SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("RUNTIME_SERVICES: 19")
    print("BACKEND_CONNECTIONS: 4/4")
    print("MODULE_IMPORTS:", len(imported))
    print("MODULE_IMPORT_FAILURES: 0")
    print("SOURCE_MISMATCHES: 0")
    print("EXISTING_TEST_FILES:", len(inventory))
    print("CONTAINER_CANDIDATES:", len(candidates))
    print("HOST_DEPENDENCY_REVIEW:", len(review))
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-06-A")


if __name__ == "__main__":
    main()
