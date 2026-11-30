import sys
import json
import time

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

TEST_DIR = ROOT / "tests"

REPORT_DIR = ROOT / "docs/profiling"

LOG_DIR = REPORT_DIR / "user_service_regression"

LOG_DIR.mkdir(parents=True, exist_ok=True)

sys.path.insert(0, str(TEST_DIR))

import test_rag_full_regression as runner


SUITES = {
    "AUTH_SCHEMA": [
        "test_auth_chat_schema.py"
    ],
    "AUTH_SERVICE": [
        "test_auth_service.py"
    ],
    "SECURE_AUTH_SERVICE": [
        "test_secure_auth_service.py",
        "test_login_security.py",
        "test_login_attempts.py"
    ],
    "AUTH_UI": [
        "test_auth_ui.py"
    ],
    "CHAT_REPOSITORY": [
        "test_chat_repository.py"
    ],
    "CHAT_PERSISTENCE_UI": [
        "test_chat_persistence_ui.py"
    ],
    "CHAT_MANAGEMENT_UI": [
        "test_chat_management_ui.py",
        "test_chat_management.py"
    ],
    "FAVORITE_REPOSITORY": [
        "test_favorite_repository.py"
    ],
    "FAVORITE_SERVICE": [
        "test_favorite_service.py"
    ],
    "FAVORITE_PERSISTENCE_UI": [
        "test_favorite_persistence_ui.py"
    ],
    "ACTIVITY_REPOSITORY": [
        "test_activity_repository.py"
    ],
    "ACTIVITY_TRACKING_UI": [
        "test_activity_tracking_ui.py"
    ],
    "POSTER_DELIVERY": [
        "test_poster_delivery.py"
    ]
}


def save_report(filename, data):

    path = REPORT_DIR / filename

    path.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    return path


def main():

    started = time.monotonic()

    runner.LOG_DIR = LOG_DIR

    runner.SUITES = SUITES

    print("===== DISCOVER USER SERVICE SUITES =====")

    discovered, missing = runner.discover_suites()

    for suite, paths in discovered.items():

        print(
            suite + ":",
            ", ".join(
                path.name for path in paths
            )
        )

    if missing:

        print("MISSING_SUITE_GROUPS:", missing)

        print("===== AVAILABLE TEST FILES =====")

        for path in sorted(TEST_DIR.glob("test_*.py")):

            print(path.name)

        raise RuntimeError(
            "REQUIRED_TEST_FILES_NOT_FOUND"
        )

    print("[PASS] All required suites available")

    print("\n===== RUN USER SERVICE REGRESSION =====")

    results = []

    for suite, paths in discovered.items():

        for path in paths:

            results.append(
                runner.run_suite(suite, path)
            )

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    complete = (
        not missing
        and failed == 0
        and bool(results)
    )

    checked_at = datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()

    summary = {
        "task": "TASK-046-03",
        "status": "PASS" if complete else "FAIL",
        "expected_suite_groups": len(SUITES),
        "discovered_suite_groups": len(discovered),
        "missing_suite_groups": missing,
        "executed_test_files": len(results),
        "passed_test_files": passed,
        "failed_test_files": failed,
        "results": results,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": checked_at
    }

    output = save_report(
        "user_service_full_regression_report.json",
        summary
    )

    print("\n===== USER SERVICE REGRESSION SUMMARY =====")
    print("EXPECTED_SUITE_GROUPS:", len(SUITES))
    print("DISCOVERED_SUITE_GROUPS:", len(discovered))
    print("MISSING_SUITE_GROUPS:", len(missing))
    print("EXECUTED_TEST_FILES:", len(results))
    print("PASSED_TEST_FILES:", passed)
    print("FAILED_TEST_FILES:", failed)
    print("TOTAL_DURATION_SECONDS:", summary["duration_seconds"])
    print("REPORT:", output)

    assert complete, "USER_SERVICE_REGRESSION_INCOMPLETE"

    print("[SUCCESS] User service full regression")

    evidence = {
        "046-01": "service_e2e_preflight_report.json",
        "046-02": "rag_full_regression_report.json",
        "046-03": "user_service_full_regression_report.json"
    }

    task_results = {}

    for task, filename in evidence.items():

        path = REPORT_DIR / filename

        assert path.is_file(), filename

        data = json.loads(
            path.read_text(encoding="utf-8")
        )

        assert data["status"] == "PASS", task

        task_results[task] = {
            "status": "PASS",
            "evidence": filename
        }

        print("[PASS] E2E evidence:", task)

    final_report = {
        "task": "TASK-046",
        "status": "PASS",
        "completed_subtasks": 3,
        "subtasks": task_results,
        "checked_at": checked_at
    }

    final_path = save_report(
        "service_e2e_final_report.json",
        final_report
    )

    print("FINAL_REPORT:", final_path)
    print("[SUCCESS] Service E2E complete")


if __name__ == "__main__":

    main()
