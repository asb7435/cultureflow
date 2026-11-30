import sys
import json

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/monitoring")
)

from operations_check import (
    aggregate,
    evaluate_component,
    collect,
    REPORT as OPERATIONS_REPORT
)

REPORT = (
    ROOT / "docs/profiling/security_operations_final_report.json"
)


def main():

    print("===== SECURITY AND OPERATIONS FINAL =====")

    expected_reports = [
        "environment_configuration_report.json",
        "secret_exposure_v2_report.json",
        "network_security_v2_report.json",
        "resource_policy_report.json",
        "service_health_test_report.json",
        "deployment_final_report.json"
    ]

    for filename in expected_reports:

        data = json.loads(
            (
                ROOT / "docs/profiling" / filename
            ).read_text(encoding="utf-8")
        )

        assert data["status"] == "PASS", filename

    print("[PASS] TC01 Previous validation evidence")

    assert aggregate([
        {"status": "NORMAL"}
    ]) == "NORMAL"

    print("[PASS] TC02 Normal aggregation")

    assert aggregate([
        {"status": "NORMAL"},
        {"status": "WARNING"}
    ]) == "WARNING"

    print("[PASS] TC03 Warning aggregation")

    assert aggregate([
        {"status": "WARNING"},
        {"status": "CRITICAL"}
    ]) == "CRITICAL"

    assert aggregate([]) == "CRITICAL"

    print("[PASS] TC04 Critical aggregation")

    def failure():

        raise RuntimeError(
            "synthetic-sensitive-error"
        )

    result = evaluate_component(
        "TEST",
        failure
    )

    assert result["status"] == "CRITICAL"

    assert (
        "synthetic-sensitive-error"
        not in json.dumps(result)
    )

    print("[PASS] TC05 Error isolation and redaction")

    report = collect(full=True)

    OPERATIONS_REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    components = {
        row["component"]: row
        for row in report["components"]
    }

    assert set(components) == {
        "ENVIRONMENT",
        "SECRET_EXPOSURE",
        "NETWORK_SECURITY",
        "RESOURCE",
        "SERVICE_HEALTH",
        "CATALOG_RECOVERY",
        "AIRFLOW_DAGS"
    }

    print("[PASS] TC06 Full operations coverage")

    print("\n===== LIVE OPERATIONS STATUS =====")

    for row in report["components"]:

        print(
            f'{row["component"]:24}'
            f' | {row["status"]:10}'
            f' | {row.get("duration_ms", 0):8.2f} ms'
        )

    assert components[
        "ENVIRONMENT"
    ]["status"] == "NORMAL"

    assert components[
        "SECRET_EXPOSURE"
    ]["status"] == "NORMAL"

    assert components[
        "NETWORK_SECURITY"
    ]["status"] == "NORMAL"

    print("[PASS] TC07 Live security validation")

    assert components[
        "RESOURCE"
    ]["status"] == "NORMAL"

    print("[PASS] TC08 Live resource status")

    assert components[
        "SERVICE_HEALTH"
    ]["healthy_count"] == 19

    assert components[
        "SERVICE_HEALTH"
    ]["status"] == "NORMAL"

    print("[PASS] TC09 All services healthy")

    assert components[
        "CATALOG_RECOVERY"
    ]["status"] == "NORMAL"

    print("[PASS] TC10 Catalog recovery evidence")

    assert components[
        "AIRFLOW_DAGS"
    ]["status"] == "NORMAL"

    print("[PASS] TC11 DAG availability")

    assert report["status"] == "NORMAL"

    assert report["normal_count"] == 7

    assert report["warning_count"] == 0

    assert report["critical_count"] == 0

    assert report[
        "automatic_recovery"
    ] is False

    assert report["containers_restarted"] == 0

    print("[PASS] TC12 Overall operations validation")

    result = {
        "task": "TASK-051-06",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "operations_status": report["status"],
        "validated_components": 7,
        "healthy_services": 19,
        "security_validation": "PASS",
        "resource_policy": "OBSERVE_ONLY",
        "catalog_recovery_evidence": "PASS",
        "automatic_recovery": False,
        "containers_restarted": 0,
        "external_security_tested": False,
        "stress_test_performed": False,
        "duration_seconds":
            report["duration_seconds"],
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            result,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== SECURITY AND OPERATIONS SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("OPERATIONS_COMPONENTS: 7")
    print("NORMAL_COMPONENTS: 7")
    print("WARNING_COMPONENTS: 0")
    print("CRITICAL_COMPONENTS: 0")
    print("HEALTHY_SERVICES: 19")
    print("SECRET_EXPOSURE: PASS")
    print("NETWORK_SECURITY: PASS")
    print("RESOURCE_STATUS: NORMAL")
    print("CATALOG_RECOVERY: PASS")
    print("AIRFLOW_DAGS: ACTIVE")
    print("SYSTEM_STATUS: NORMAL")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)

    print("[SUCCESS] TASK-051-06")
    print("[SUCCESS] TASK-051 COMPLETE")


if __name__ == "__main__":

    main()
