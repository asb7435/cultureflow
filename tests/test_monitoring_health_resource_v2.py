import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch, Mock

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/monitoring")
)

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import check_health
import check_resources
import deploy_culturelink as deployment

REPORT = (
    ROOT / "docs/profiling"
    / "monitoring_health_resource_v2_report.json"
)

MIB = 1024 ** 2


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

    print("===== HEALTH AND RESOURCE V2 =====")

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

    def verify_inventory():

        assert len(before) == 19

        assert set(before) == (
            check_health.EXPECTED_SERVICES
        )

        assert set(before) == set(
            check_health.CHECKS
        )

        assert sum(
            row["running"]
            for row in before.values()
        ) == 18

        return {
            "runtime_services": 19,
            "running_services": 18,
            "health_checks": 19
        }

    def verify_policy():

        policy = check_resources.load_policy()

        assert policy["policy_version"] == "1.1"

        limits = policy[
            "recommended_memory_limits_mib"
        ]

        assert set(limits) == set(before)

        assert limits["culturelink"] == 512

        assert "streamlit" not in policy.get(
            "planned_service_limits_mib", {}
        )

        state["policy"] = policy

        return {
            "policy_version": "1.1",
            "policy_services": len(limits),
            "culturelink_limit_mib": 512
        }

    def verify_readiness():

        result = check_health.check_culturelink()

        assert result["ready"] is True

        assert result["http_status"] == 200

        return result

    def verify_failed_readiness():

        rejected = 0

        cases = [
            (503, "unavailable"),
            (200, "invalid response"),
            (302, "redirect")
        ]

        for status, body in cases:

            response = Mock(
                status_code=status,
                text=body
            )

            with patch.object(
                check_health.SESSION,
                "get",
                return_value=response
            ):

                result = check_health.evaluate(
                    "culturelink",
                    check_health.check_culturelink,
                    {
                        "running": True,
                        "oom_killed": False
                    }
                )

                assert result["status"] == (
                    "UNHEALTHY"
                )

                rejected += 1

        return {
            "invalid_responses_rejected": rejected,
            "actual_service_stopped": False
        }

    def verify_connection_failure():

        import requests

        with patch.object(
            check_health.SESSION,
            "get",
            side_effect=requests.ConnectionError(
                "Synthetic connection failure"
            )
        ):

            result = check_health.evaluate(
                "culturelink",
                check_health.check_culturelink,
                {
                    "running": True,
                    "oom_killed": False
                }
            )

        assert result["status"] == "UNHEALTHY"

        assert result["error_type"] == (
            "ConnectionError"
        )

        return {
            "connection_failure_detected": True,
            "actual_network_modified": False
        }

    def verify_health_monitor():

        report = check_health.collect()

        state["health"] = report

        assert report["service_count"] == 19

        assert report["healthy_count"] == 19

        assert report["unhealthy_count"] == 0

        assert report["status"] == "HEALTHY"

        save_json(
            check_health.REPORT,
            report
        )

        return {
            "service_count": report["service_count"],
            "healthy_count": report["healthy_count"],
            "unhealthy_count": report["unhealthy_count"]
        }

    def verify_actual_memory_limit():

        info = deployment.inspect_container(
            "cultureflow-culturelink"
        )

        assert info["HostConfig"]["Memory"] == (
            512 * MIB
        )

        return {
            "docker_enforced_limit_mib": 512,
            "container_user": info["Config"]["User"]
        }

    def verify_resource_monitor():

        report = check_resources.collect()

        state["resources"] = report

        assert len(report["services"]) == 18

        assert {
            row["service"]
            for row in report["services"]
        } == (
            set(before) - {"airflow-init"}
        )

        assert report["enforcement_mode"] == (
            "OBSERVE_ONLY"
        )

        assert report["status"] in {
            "NORMAL",
            "WARNING",
            "CRITICAL"
        }

        save_json(
            check_resources.REPORT_PATH,
            report
        )

        return {
            "monitored_running_services": 18,
            "system_status": report["status"],
            "host_available_mib": round(
                report["host"]["available_mib"], 2
            ),
            "finding_count": len(
                report["findings"]
            )
        }

    def verify_culturelink_resources():

        report = state["resources"]

        matches = [
            row
            for row in report["services"]
            if row["service"] == "culturelink"
        ]

        assert len(matches) == 1

        row = matches[0]

        assert row["reference_limit_mib"] == 512

        assert row["limit_source"] == (
            "ENFORCED_LIMIT"
        )

        assert row["memory_mib"] > 0

        assert not row["oom_killed"]

        return {
            "memory_mib": row["memory_mib"],
            "memory_percent": row["memory_percent"],
            "cpu_percent": row["cpu_percent"],
            "reference_limit_mib": 512,
            "limit_source": row["limit_source"],
            "resource_status": row["status"]
        }

    def verify_thresholds():

        policy = state["policy"]

        limits = policy[
            "container_memory_percent"
        ]

        classify = check_resources.classify_high

        assert classify(79.99, limits) == "NORMAL"

        assert classify(80, limits) == "WARNING"

        assert classify(94.99, limits) == "WARNING"

        assert classify(95, limits) == "CRITICAL"

        assert classify(100, limits) == "CRITICAL"

        return {
            "threshold_cases_passed": 5,
            "warning_threshold_percent": 80,
            "critical_threshold_percent": 95,
            "warning_threshold_mib": 409.6,
            "critical_threshold_mib": 486.4
        }

    def verify_observe_only():

        policy = state["policy"]

        assert policy["automatic_restart"] is False

        assert policy["automatic_container_stop"] is False

        assert policy["enforcement_mode"] == (
            "OBSERVE_ONLY"
        )

        return {
            "automatic_restart": False,
            "automatic_container_stop": False,
            "enforcement_mode": "OBSERVE_ONLY"
        }

    def verify_stability():

        after = deployment.inspect_runtime()

        assert before == after

        info = deployment.inspect_container(
            "cultureflow-culturelink"
        )

        assert info["State"]["Running"]

        assert not info["State"]["OOMKilled"]

        assert info["State"]["Health"]["Status"] == (
            "healthy"
        )

        return {
            "infrastructure_unchanged": True,
            "oom_killed": False,
            "restart_count": info["RestartCount"]
        }

    checks = [
        (1, "Service inventory", verify_inventory),
        (2, "Resource policy V1.1", verify_policy),
        (3, "Live CultureLink readiness", verify_readiness),
        (4, "Invalid readiness rejection", verify_failed_readiness),
        (5, "Connection failure detection", verify_connection_failure),
        (6, "Live service health monitor", verify_health_monitor),
        (7, "Docker memory limit", verify_actual_memory_limit),
        (8, "Live resource monitor", verify_resource_monitor),
        (9, "CultureLink resource metrics", verify_culturelink_resources),
        (10, "Resource threshold boundaries", verify_thresholds),
        (11, "Observe-only safety policy", verify_observe_only),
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

    health = state.get("health", {})
    resources = state.get("resources", {})

    report = {
        "task": "TASK-052-07-C",
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "results": results,
        "health_services": health.get(
            "service_count"
        ),
        "healthy_services": health.get(
            "healthy_count"
        ),
        "monitored_running_services": len(
            resources.get("services", [])
        ),
        "resource_status": resources.get(
            "status"
        ),
        "resource_policy_version": "1.1",
        "image_rebuilt": False,
        "database_modified": False,
        "dag_triggered": False,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    save_json(REPORT, report)

    print("\n===== HEALTH RESOURCE V2 SUMMARY =====")
    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("HEALTH_SERVICES:", report["health_services"])
    print("HEALTHY_SERVICES:", report["healthy_services"])
    print("MONITORED_RUNNING_SERVICES:",
          report["monitored_running_services"])
    print("RESOURCE_STATUS:", report["resource_status"])
    print("RESOURCE_POLICY_VERSION: 1.1")
    print("IMAGE_REBUILT: False")
    print("DATABASE_MODIFIED: False")
    print("DAG_TRIGGERED: False")
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "MONITORING_V2_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-07-C")


if __name__ == "__main__":
    main()
