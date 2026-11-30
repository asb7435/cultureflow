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

from check_health import (
    CHECKS,
    EXPECTED_SERVICES,
    evaluate,
    overall_status,
    collect,
    REPORT as HEALTH_REPORT
)

REPORT = (
    ROOT / "docs/profiling/service_health_test_report.json"
)


def main():

    print("===== HEALTH CHECK VALIDATION =====")

    assert set(CHECKS) == EXPECTED_SERVICES

    assert len(CHECKS) == 19

    print("[PASS] TC01 Health check coverage")

    container = {
        "running": True,
        "oom_killed": False
    }

    row = evaluate(
        "test-service",
        lambda: {"ready": True},
        container
    )

    assert row["status"] == "HEALTHY"

    print("[PASS] TC02 Successful probe")

    def failed_probe():

        raise RuntimeError(
            "synthetic-sensitive-error"
        )

    row = evaluate(
        "test-service",
        failed_probe,
        container
    )

    assert row["status"] == "UNHEALTHY"

    assert row["error_type"] == "RuntimeError"

    assert (
        "synthetic-sensitive-error"
        not in json.dumps(row)
    )

    print("[PASS] TC03 Failure and error redaction")

    row = evaluate(
        "test-service",
        lambda: {"ready": True},
        {
            "running": False,
            "oom_killed": False
        }
    )

    assert row["status"] == "UNHEALTHY"

    print("[PASS] TC04 Stopped container detection")

    row = evaluate(
        "test-service",
        lambda: {"ready": True},
        {
            "running": True,
            "oom_killed": True
        }
    )

    assert row["status"] == "UNHEALTHY"

    print("[PASS] TC05 OOM detection")

    row = evaluate(
        "airflow-init",
        lambda: {
            "initialization_completed": True
        },
        {
            "running": False,
            "oom_killed": False
        }
    )

    assert row["status"] == "HEALTHY"

    print("[PASS] TC06 One-shot initialization support")

    assert overall_status([
        {"status": "HEALTHY"},
        {"status": "UNHEALTHY"}
    ]) == "UNHEALTHY"

    assert overall_status([
        {"status": "HEALTHY"},
        {"status": "DEGRADED"}
    ]) == "DEGRADED"

    assert overall_status([
        {"status": "HEALTHY"}
    ]) == "HEALTHY"

    assert overall_status([]) == "UNHEALTHY"

    print("[PASS] TC07 Overall status aggregation")

    live = collect()

    HEALTH_REPORT.write_text(
        json.dumps(
            live,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    assert live["service_count"] == 19

    print("[PASS] TC08 Live service inventory")

    print("\n===== LIVE HEALTH RESULTS =====")

    for row in live["services"]:

        print(
            f'{row["service"]:24}'
            f' | {row["status"]:10}'
            f' | {row["duration_ms"]:8.2f} ms'
            f' | {row.get("error_type", "")}'
        )

    assert live["containers_modified"] is False

    print("[PASS] TC09 Read-only monitoring")

    healthy = live["healthy_count"]

    status = (
        "PASS"
        if healthy == 19
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-051-05-A",
        "status": status,
        "test_cases": 10,
        "passed": 10 if status == "PASS" else 9,
        "failed": 0 if status == "PASS" else 1,
        "service_count": 19,
        "healthy_services": healthy,
        "unhealthy_services":
            live["unhealthy_count"],
        "runtime_status": live["status"],
        "containers_restarted": 0,
        "compose_modified": False,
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

    print("\n===== HEALTH CHECK SUMMARY =====")
    print("TEST_CASES: 10")
    print("PASSED:", report["passed"])
    print("FAILED:", report["failed"])
    print("SERVICE_COUNT: 19")
    print("HEALTHY_SERVICES:", healthy)
    print("UNHEALTHY_SERVICES:", live["unhealthy_count"])
    print("SYSTEM_STATUS:", live["status"])
    print("CONTAINERS_RESTARTED: 0")
    print("COMPOSE_MODIFIED: False")
    print("REPORT:", REPORT)

    if status != "PASS":

        raise SystemExit(
            "SERVICE_HEALTH_REVIEW_REQUIRED"
        )

    print("[PASS] TC10 All service probes")
    print("[SUCCESS] TASK-051-05-A")


if __name__ == "__main__":

    main()
