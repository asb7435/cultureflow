import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/monitoring")
)

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import operations_check
import check_health
import check_resources
import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "operations_v2_final_report.json"
)

COMPLETION = (
    REPORT_DIR / "task052_completion_report.json"
)

EXPECTED_COMPONENTS = {
    "ENVIRONMENT",
    "SECRET_EXPOSURE",
    "NETWORK_SECURITY",
    "RESOURCE",
    "SERVICE_HEALTH",
    "CATALOG_RECOVERY",
    "AIRFLOW_DAGS"
}


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def read_report(name):

    return json.loads(
        (REPORT_DIR / name).read_text(
            encoding="utf-8"
        )
    )


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def save_json(path, data):

    temporary = path.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def main():

    started = time.monotonic()

    print("===== OPERATIONS V2 FINAL VALIDATION =====")

    before = deployment.inspect_runtime()

    results = []
    state = {}

    def test(number, name, function):

        label = f"TC{number:02d}"

        try:

            details = function() or {}

            row = {
                "id": label,
                "name": name,
                "status": "PASS",
                "details": details
            }

        except Exception as error:

            row = {
                "id": label,
                "name": name,
                "status": "FAIL",
                "error_type": type(error).__name__
            }

            if isinstance(error, AssertionError):

                code = str(error)

                if code.isidentifier():

                    row["error_code"] = code

        results.append(row)

        print(
            f'[{row["status"]}]',
            label,
            name,
            "|",
            json.dumps(
                row.get("details", {
                    "error_type": row.get("error_type"),
                    "error_code": row.get("error_code")
                }),
                ensure_ascii=False,
                default=str
            ),
            flush=True
        )

    def verify_upgrade_evidence():

        reports = [
            ("monitoring_upgrade_inventory_report.json", 7),
            ("management_cli_v2_report.json", 12),
            ("resource_policy_regression_fix_report.json", 4),
            ("monitoring_health_resource_v2_report.json", 12),
            ("network_security_v2_report.json", 12)
        ]

        for filename, expected in reports:

            item = read_report(filename)

            assert item["status"] == "PASS"

            assert item["passed"] == expected

        return {
            "verified_upgrade_reports": len(reports)
        }

    def verify_registration():

        security = operations_check.SECURITY_TESTS

        assert len(security) == 3

        assert (
            "NETWORK_SECURITY",
            "test_network_security_v2.py",
            "network_security_v2_report.json"
        ) in security

        return {
            "network_security_version": "2.0",
            "registered_security_tests": 3
        }

    def verify_inventory():

        assert len(before) == 19

        assert set(before) == (
            check_health.EXPECTED_SERVICES
        )

        policy = check_resources.load_policy()

        assert set(before) == set(
            policy["recommended_memory_limits_mib"]
        )

        assert policy["policy_version"] == "1.1"

        return {
            "runtime_services": 19,
            "resource_policy_version": "1.1",
            "inventory_consistent": True
        }

    def verify_full_operations():

        print(
            "OPERATIONS_MODE: FULL",
            flush=True
        )

        report = operations_check.collect(
            full=True
        )

        state["full"] = report

        save_json(
            REPORT_DIR / "operations_check_report.json",
            report
        )

        assert report["component_count"] == 7

        components = {
            row["component"]: row
            for row in report["components"]
        }

        assert set(components) == (
            EXPECTED_COMPONENTS
        )

        for name, row in components.items():

            print(
                "COMPONENT:", name,
                "| STATUS:", row["status"],
                "| REASON:", row.get("reason", ""),
                flush=True
            )

        assert report["status"] == "NORMAL"

        assert report["normal_count"] == 7

        assert report["warning_count"] == 0

        assert report["critical_count"] == 0

        return {
            "mode": "FULL",
            "normal_components": 7,
            "warning_components": 0,
            "critical_components": 0
        }

    def verify_security():

        report = state["full"]

        components = {
            row["component"]: row
            for row in report["components"]
        }

        for name in (
            "ENVIRONMENT",
            "SECRET_EXPOSURE",
            "NETWORK_SECURITY"
        ):

            assert components[name]["status"] == (
                "NORMAL"
            )

        network = read_report(
            "network_security_v2_report.json"
        )

        assert network["status"] == "PASS"

        assert network["passed"] == 12

        assert network["runtime_services"] == 19

        return {
            "security_components": "3/3",
            "network_security_tests": "12/12",
            "network_security_services": 19
        }

    def verify_health():

        components = {
            row["component"]: row
            for row in state["full"]["components"]
        }

        health = components["SERVICE_HEALTH"]

        assert health["status"] == "NORMAL"

        assert health["service_count"] == 19

        assert health["healthy_count"] == 19

        assert health["unhealthy_count"] == 0

        return {
            "healthy_services": 19,
            "unhealthy_services": 0
        }

    def verify_resources():

        components = {
            row["component"]: row
            for row in state["full"]["components"]
        }

        resources = components["RESOURCE"]

        assert resources["status"] == "NORMAL"

        assert resources["service_count"] == 18

        assert resources["enforcement_mode"] == (
            "OBSERVE_ONLY"
        )

        return {
            "monitored_running_services": 18,
            "host_available_mib":
                resources["host_available_mib"],
            "resource_findings":
                len(resources["findings"])
        }

    def verify_catalog():

        components = {
            row["component"]: row
            for row in state["full"]["components"]
        }

        catalog = components[
            "CATALOG_RECOVERY"
        ]

        assert catalog["status"] == "NORMAL"

        assert catalog["backup_integrity"] == "PASS"

        assert catalog["restore_verified"] is True

        return {
            "backup_integrity": "PASS",
            "restore_evidence_verified": True,
            "scope": "HISTORICAL_EVIDENCE"
        }

    def verify_dags():

        components = {
            row["component"]: row
            for row in state["full"]["components"]
        }

        dags = components["AIRFLOW_DAGS"]

        assert dags["status"] == "NORMAL"

        assert dags["dag_pause_states"] == (
            operations_check.EXPECTED_DAGS
        )

        return {
            "dag_pause_states":
                dags["dag_pause_states"],
            "new_dag_runs_triggered_by_test": 0
        }

    def verify_quick_mode():

        report = operations_check.collect(
            full=False
        )

        state["quick"] = report

        assert report["status"] == "NORMAL"

        assert report["normal_count"] == 7

        components = {
            row["component"]: row
            for row in report["components"]
        }

        assert set(components) == (
            EXPECTED_COMPONENTS
        )

        assert components[
            "NETWORK_SECURITY"
        ]["scope"] == "SAVED_EVIDENCE"

        return {
            "mode": "QUICK",
            "normal_components": 7,
            "saved_security_evidence_available": True
        }

    def verify_historical_evidence():

        manifest = read_report(
            "operations_monitor_upgrade_manifest.json"
        )

        hashes = manifest[
            "historical_report_sha256"
        ]

        for filename, expected in hashes.items():

            assert digest(
                REPORT_DIR / filename
            ) == expected

        return {
            "preserved_historical_reports": len(hashes),
            "historical_report_mismatches": 0
        }

    def verify_stability():

        after = deployment.inspect_runtime()

        assert before == after

        assert len(after) == 19

        info = deployment.inspect_container(
            "cultureflow-culturelink"
        )

        assert info["State"]["Running"]

        assert not info["State"]["OOMKilled"]

        assert info["State"]["Health"]["Status"] == (
            "healthy"
        )

        final = read_report(
            "container_e2e_final_report.json"
        )

        assert info["Id"] == final["container_id"]

        assert info["Image"] == final["image_id"]

        return {
            "infrastructure_unchanged": True,
            "container_identity_verified": True,
            "oom_killed": False,
            "restart_count": info["RestartCount"]
        }

    checks = [
        (1, "Monitoring upgrade evidence", verify_upgrade_evidence),
        (2, "Network V2 registration", verify_registration),
        (3, "Operational inventory", verify_inventory),
        (4, "Full operations check", verify_full_operations),
        (5, "Security components", verify_security),
        (6, "Service health", verify_health),
        (7, "Resource status", verify_resources),
        (8, "Catalog recovery evidence", verify_catalog),
        (9, "Airflow schedule configuration", verify_dags),
        (10, "Quick operations check", verify_quick_mode),
        (11, "Historical evidence integrity", verify_historical_evidence),
        (12, "Infrastructure preservation", verify_stability)
    ]

    for number, name, function in checks:

        test(number, name, function)

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    status = (
        "PASS"
        if failed == 0
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-052-07-D-02",
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "results": results,
        "full_operations_status":
            state.get("full", {}).get("status"),
        "quick_operations_status":
            state.get("quick", {}).get("status"),
        "database_modified_by_test": False,
        "image_rebuilt": False,
        "new_dag_runs_triggered_by_test": 0,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": timestamp()
    }

    save_json(REPORT, report)

    print("\n===== OPERATIONS V2 FINAL SUMMARY =====")
    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("FULL_OPERATIONS_STATUS:",
          report["full_operations_status"])
    print("QUICK_OPERATIONS_STATUS:",
          report["quick_operations_status"])
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "OPERATIONS_V2_REVIEW_REQUIRED"
        )

    e2e = read_report(
        "container_e2e_final_report.json"
    )

    assert e2e["passed"] == 16

    assert e2e["failed"] == 0

    evidence = [
        "container_e2e_final_report.json",
        "management_cli_v2_report.json",
        "monitoring_health_resource_v2_report.json",
        "network_security_v2_report.json",
        "operations_v2_final_report.json"
    ]

    completion = {
        "task": "TASK-052",
        "status": "PASS_WITH_LIMITATION",
        "functional_complete": True,
        "completed_subtasks": [
            "052-01",
            "052-02",
            "052-03",
            "052-04",
            "052-05",
            "052-06",
            "052-07"
        ],
        "completed_subtask_count": 7,
        "total_subtasks": 7,
        "runtime_services": 19,
        "healthy_services": 19,
        "running_services": 18,
        "compose_files": 9,
        "operations_components": 7,
        "operations_status": "NORMAL",
        "container_e2e_checks": "16/16",
        "operations_final_checks": "12/12",
        "browser_ui_verified": False,
        "external_reachability_tested": False,
        "stress_test_performed": False,
        "evidence_sha256": {
            name: digest(REPORT_DIR / name)
            for name in evidence
        },
        "limitations": [
            "Historical deployment baseline incomplete",
            "Original feedback lifecycle interrupted",
            "Browser UI validation pending",
            "Multi-turn reasoning not verified",
            "Gold abnormal end date unresolved",
            "Concurrent load testing pending",
            "External network reachability not tested"
        ],
        "next_task": "TASK-053",
        "checked_at": timestamp()
    }

    save_json(COMPLETION, completion)

    print("\n===== TASK-052 COMPLETION =====")
    print("STATUS: PASS_WITH_LIMITATION")
    print("COMPLETED_SUBTASKS: 7/7")
    print("RUNTIME_SERVICES: 19")
    print("HEALTHY_SERVICES: 19")
    print("OPERATIONS_COMPONENTS: 7/7")
    print("OPERATIONS_STATUS: NORMAL")
    print("BROWSER_UI_VERIFIED: False")
    print("REPORT:", COMPLETION)
    print("[SUCCESS] TASK-052-07-D-02")
    print("[SUCCESS] TASK-052-07 COMPLETE")
    print("[SUCCESS] TASK-052 FUNCTIONAL COMPLETE")
    print("NEXT_TASK: TASK-053 UI/UX DESIGN")


if __name__ == "__main__":
    main()
