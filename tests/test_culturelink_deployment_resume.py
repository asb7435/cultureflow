import sys
import json
import time

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR
    / "culturelink_deployment_resume_report.json"
)

DEPLOYMENT_REPORT = (
    REPORT_DIR
    / "culturelink_deployment_report.json"
)

DIAGNOSTICS_REPORT = (
    REPORT_DIR
    / "culturelink_mysql_diagnostics_report.json"
)


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def save_json(path, data):

    temporary = path.with_suffix(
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

    temporary.replace(path)


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def main():

    started = time.monotonic()

    print("===== CULTURELINK DEPLOYMENT RESUME =====")

    previous = load_json(
        DEPLOYMENT_REPORT
    )

    assert previous["status"] in {
        "REVIEW_REQUIRED",
        "PASS"
    }

    assert previous["image_built"] is True

    assert previous["service_started"] is True

    completed = set(
        previous["completed_checks"]
    )

    assert {
        f"TC{number:02d}"
        for number in range(1, 12)
    } <= completed

    print("[PASS] TC01 Previous deployment evidence")

    diagnostics = load_json(
        DIAGNOSTICS_REPORT
    )

    assert diagnostics["status"] == "PASS"

    assert diagnostics["passed"] == 8

    assert diagnostics["failed"] == 0

    print("[PASS] TC02 Corrected MySQL diagnostics")

    before = deployment.inspect_runtime()

    assert len(before) == 19

    assert before["culturelink"]["running"]

    assert all(
        item["running"]
        for name, item in before.items()
        if name != "airflow-init"
    )

    print("[PASS] TC03 Runtime service inventory")

    image = deployment.inspect_image()

    assert image["Id"] == previous["image_id"]

    info = deployment.inspect_container(
        deployment.CONTAINER
    )

    assert info["Image"] == image["Id"]

    original_container_id = info["Id"]

    print("[PASS] TC04 Existing image preserved")

    # Verify deployment configuration again.

    runtime = deployment.verify_runtime(info)

    print("[PASS] TC05 Runtime security configuration")

    http = deployment.verify_http()

    print("[PASS] TC06 Streamlit HTTP readiness")

    # This reuses the corrected MySQL schema contract.

    backends = (
        deployment.verify_backend_connections()
    )

    assert len(backends) == 4

    assert all(
        row["status"] == "PASS"
        for row in backends.values()
    )

    assert backends["mysql"][
        "required_tables"
    ] == 7

    print("[PASS] TC07 All backend connections")

    after = deployment.inspect_runtime()

    assert before == after

    print("[PASS] TC08 Infrastructure unchanged during resume")

    current = deployment.inspect_container(
        deployment.CONTAINER
    )

    assert current["Id"] == original_container_id

    assert current["Image"] == image["Id"]

    assert current["RestartCount"] == 0

    assert not current["State"]["OOMKilled"]

    assert current["State"]["Running"]

    assert (
        current["State"]["Health"]["Status"]
        == "healthy"
    )

    print("[PASS] TC09 Container stability")

    result = {
        "task": "TASK-052-05-B",
        "status": "PASS",
        "test_cases": 10,
        "passed": 10,
        "failed": 0,
        "root_cause": "MYSQL_TEST_TABLE_NAME_MISMATCH",
        "corrected_table": "auth_login_attempts",
        "image_id": image["Id"],
        "container_id": original_container_id,
        "image_rebuilt": False,
        "database_modified": False,
        "containers_restarted": 0,
        "runtime_services": len(after),
        "backend_connections": backends,
        "backend_connections_verified": 4,
        "runtime": runtime,
        "http_validation": http,
        "full_rag_e2e_verified": False,
        "original_deployment_lifecycle_baseline_available": False,
        "infrastructure_unchanged_during_resume": True,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": timestamp()
    }

    # Preserve the original failed deployment evidence.

    archive = (
        ROOT
        / "data/backups/service"
        / (
            "culturelink_deployment_original_"
            + datetime.now().strftime(
                "%Y%m%d_%H%M%S_%f"
            )
            + ".json"
        )
    )

    save_json(archive, previous)

    # Original TC13 compared the infrastructure before
    # the initial build with the final runtime state.
    # That initial baseline was not persisted.
    # Do not mark it as verified retroactively.

    previous.update({
        "status": "PASS_WITH_LIMITATION",
        "test_cases": 14,
        "passed": 13,
        "failed": 0,
        "unverified_checks": ["TC13"],
        "completed_checks": [
            f"TC{number:02d}"
            for number in range(1, 15)
            if number != 13
        ],
        "backend_connections": backends,
        "backend_connections_verified": 4,
        "runtime": runtime,
        "http_validation": http,
        "runtime_services": 19,
        "full_rag_e2e_verified": False,
        "browser_ui_verified": False,
        "public_internet_exposed": False,
        "schema_contract_corrected": True,
        "infrastructure_unchanged_during_resume": True,
        "resume_report": str(
            REPORT.relative_to(ROOT)
        ),
        "original_report_archive": str(
            archive.relative_to(ROOT)
        ),
        "checked_at": timestamp()
    })

    previous.pop("error_type", None)
    previous.pop("failure_at", None)

    save_json(REPORT, result)

    save_json(
        DEPLOYMENT_REPORT,
        previous
    )

    assert load_json(REPORT)["status"] == "PASS"

    assert load_json(
        DEPLOYMENT_REPORT
    )["backend_connections_verified"] == 4

    print("[PASS] TC10 Deployment evidence updated")

    print("\n===== DEPLOYMENT RESUME SUMMARY =====")
    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")
    print("ROOT_CAUSE: MYSQL_TEST_TABLE_NAME_MISMATCH")
    print("MYSQL_REQUIRED_TABLES: 7/7")
    print("BACKEND_CONNECTIONS: 4/4")
    print("RUNTIME_SERVICES: 19")
    print("CONTAINER_HEALTH: HEALTHY")
    print("HTTP_STATUS: 200")
    print("IMAGE_REBUILT: False")
    print("DATABASE_MODIFIED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("INFRASTRUCTURE_UNCHANGED_DURING_RESUME: True")
    print("ORIGINAL_DEPLOYMENT_CHECKS: 13/14")
    print("ORIGINAL_UNVERIFIED_CHECK: TC13")
    print("SERVICE_URL: http://127.0.0.1:18501")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-05-B")
    print("[SUCCESS] TASK-052-05 FUNCTIONAL DEPLOYMENT")


if __name__ == "__main__":

    main()
