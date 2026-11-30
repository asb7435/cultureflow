import sys
import json
import time
import shutil

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "scripts/deployment"))

import test_container_feedback_e2e as feedback
import test_feedback_cdc_diagnostics as diagnostics
import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

SOURCE = (
    REPORT_DIR
    / "container_feedback_e2e_report.json"
)

RECOVERY = (
    REPORT_DIR
    / "feedback_cdc_recovery_report.json"
)

REPORT = (
    REPORT_DIR
    / "feedback_resume_report.json"
)

CLEANUP_RUN_ID = (
    "manual__2026-11-30T05:38:35.525699+00:00"
)

CONTAINER = "cultureflow-culturelink"

OLD_USER = 73
NEW_USER = 74


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def save_json(path, data):

    temporary = path.with_suffix(".json.tmp")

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


def mysql_clean(state):

    return all(
        value == 0
        for value in state["mysql"].values()
    )


def downstream_clean(state):

    return (
        all(
            value["active"] == 0
            for value in state["silver"].values()
        )
        and state["gold"]["user_preferences"] == 0
    )


def wait_existing_run():

    started = time.monotonic()

    previous = None

    while time.monotonic() - started < 900:

        row = feedback.find_run(
            CLEANUP_RUN_ID
        )

        assert row is not None, (
            "CLEANUP_RUN_NOT_FOUND"
        )

        state = str(
            row.get("state", "")
        ).lower()

        if state != previous:

            print(
                "EXISTING_CDC_STATE:", state,
                flush=True
            )

            previous = state

        if state == "success":

            return {
                "run_id": CLEANUP_RUN_ID,
                "status": "SUCCESS",
                "new_dag_triggered": False
            }

        if state in {
            "failed", "upstream_failed"
        }:

            raise RuntimeError(
                "EXISTING_CLEANUP_DAG_FAILED"
            )

        time.sleep(15)

    raise TimeoutError(
        "EXISTING_CLEANUP_DAG_TIMEOUT"
    )


def main():

    print("===== FEEDBACK VALIDATION RESUME =====")

    report = {
        "task": "TASK-052-06-E-03",
        "status": "RUNNING",
        "checks": {},
        "started_at": timestamp(),
        "new_test_users_created": 0,
        "new_dag_runs_triggered": 0
    }

    save_json(REPORT, report)

    try:

        previous = read_json(SOURCE)

        recovery = read_json(RECOVERY)

        identity = previous["test_identity"]

        assert int(identity["user_id"]) == NEW_USER

        assert identity["email"].startswith(
            "culturelink-feedback-"
        )

        assert identity["email"].endswith(
            "@example.invalid"
        )

        assert int(
            recovery["previous_test_user_id"]
        ) == OLD_USER

        existing_results = previous["results"]

        existing_passed = {
            row["id"]
            for row in existing_results
            if row["status"] == "PASS"
        }

        required = {
            f"TC{number:02d}"
            for number in range(1, 11)
        }

        assert required <= existing_passed, (
            "PREVIOUS_TEST_EVIDENCE_INCOMPLETE"
        )

        assert recovery["checks"][
            "previous_cleanup"
        ] is True

        backup = (
            ROOT / "data/backups/service"
            / datetime.now().strftime(
                "feedback_resume_%Y%m%d_%H%M%S_%f"
            )
        )

        backup.mkdir(parents=True)

        shutil.copy2(
            SOURCE,
            backup / SOURCE.name
        )

        shutil.copy2(
            RECOVERY,
            backup / RECOVERY.name
        )

        report["backup_directory"] = str(backup)

        report["checks"][
            "previous_evidence"
        ] = True

        print("[PASS] TC01 Previous 10 successful checks preserved")

        before = deployment.inspect_runtime()

        info = deployment.inspect_container(
            CONTAINER
        )

        deploy_report = read_json(
            REPORT_DIR
            / "temporal_v2_deployment_report.json"
        )

        assert info["Id"] == (
            deploy_report["new_container_id"]
        )

        assert info["Image"] == (
            deploy_report["new_image_id"]
        )

        assert len(before) == 19

        print("[PASS] TC02 Deployment identity")

        cleanup = wait_existing_run()

        report["checks"][
            "existing_cleanup_dag"
        ] = cleanup

        save_json(REPORT, report)

        print("[PASS] TC03 Existing cleanup DAG success")

        states = diagnostics.task_states(
            CLEANUP_RUN_ID
        )

        assert len(states) == 8

        assert all(
            str(row.get("state")).lower()
            == "success"
            for row in states
        )

        report["checks"][
            "cleanup_dag_tasks"
        ] = states

        print("[PASS] TC04 Cleanup DAG tasks: 8/8")

        for uid in (OLD_USER, NEW_USER):

            state = diagnostics.verify_user_state(
                uid
            )

            print(
                "USER_STATE:", uid,
                json.dumps(
                    state,
                    ensure_ascii=False
                )
            )

            assert mysql_clean(state), (
                "MYSQL_TEST_DATA_REMAINS"
            )

            assert downstream_clean(state), (
                "DOWNSTREAM_TEST_DATA_REMAINS"
            )

            report["checks"][
                f"user_{uid}_cleanup"
            ] = state

            save_json(REPORT, report)

        print("[PASS] TC05 Previous and new user cleanup")

        evidence = previous["evidence"]

        baseline = evidence[
            "TC03"
        ]["recommendation"]

        updated = evidence[
            "TC09"
        ]["recommendation"]

        key = identity["event_key"]

        def find_event(result):

            matches = [
                row for row in result["results"]
                if row["event_key"] == key
            ]

            assert len(matches) == 1

            return matches[0]

        first = find_event(baseline)
        second = find_event(updated)

        assert baseline[
            "personalization_mode"
        ] == "COLD_START"

        assert updated[
            "personalization_mode"
        ] == "BEHAVIOR_BASED"

        assert first["preference_score"] == 0

        assert second["preference_score"] == 1

        assert abs(
            first["semantic_score"]
            - second["semantic_score"]
        ) < 1e-8

        assert abs(
            first["engagement_score"]
            - second["engagement_score"]
        ) < 1e-8

        before_score = first[
            "recommendation_score"
        ]

        after_score = second[
            "recommendation_score"
        ]

        score_delta = (
            after_score - before_score
        )

        assert abs(score_delta - 0.2) < 1e-8

        report["checks"]["personalization"] = {
            "before_mode": "COLD_START",
            "after_mode": "BEHAVIOR_BASED",
            "before_score": before_score,
            "after_score": after_score,
            "score_delta": score_delta,
            "score_increase_percent": round(
                score_delta / before_score * 100,
                2
            )
        }

        print("[PASS] TC06 Personalization evidence reconciliation")

        after = deployment.inspect_runtime()

        current = deployment.inspect_container(
            CONTAINER
        )

        assert before == after

        assert current["Id"] == info["Id"]

        assert current["Image"] == info["Image"]

        assert current["State"]["Running"]

        assert not current["State"]["OOMKilled"]

        assert current["RestartCount"] == (
            info["RestartCount"]
        )

        assert current["State"]["Health"]["Status"] == (
            "healthy"
        )

        report["checks"][
            "resume_container_stability"
        ] = True

        print("[PASS] TC07 Container stability during resume")

        # Merge verified cleanup evidence with
        # the preserved successful checks.
        # Do not claim uninterrupted lifecycle
        # verification across the Ctrl+C gap.

        results = [
            row for row in existing_results
            if row["id"] in required
        ]

        results.append({
            "id": "TC11",
            "name": "CDC deletion propagation",
            "status": "PASS",
            "verification": "RESUMED"
        })

        results.append({
            "id": "TC12",
            "name": "Container stability",
            "status": "PASS",
            "verification": "RESUME_WINDOW_ONLY"
        })

        evidence["TC11"] = {
            "cdc_run": cleanup,
            "remaining_active_silver_rows": {
                key: value["active"]
                for key, value in report["checks"][
                    f"user_{NEW_USER}_cleanup"
                ]["silver"].items()
            },
            "remaining_gold_preferences": 0
        }

        evidence["TC12"] = {
            "runtime_services": 19,
            "infrastructure_unchanged_during_resume": True,
            "full_original_lifecycle_verified": False,
            "oom_killed": False,
            "restart_count": current["RestartCount"]
        }

        previous.update({
            "status": "PASS_WITH_LIMITATION",
            "results": results,
            "test_cases": 12,
            "passed": 12,
            "failed": 0,
            "skipped": [],
            "source_cleanup_verified": True,
            "downstream_cleanup_verified": True,
            "feedback_loop_verified": True,
            "resumed_after_interrupt": True,
            "full_original_lifecycle_verified": False,
            "container_id": current["Id"],
            "image_id": current["Image"],
            "checked_at": timestamp()
        })

        save_json(SOURCE, previous)

        report.update({
            "status": "PASS",
            "test_cases": 7,
            "passed": 7,
            "failed": 0,
            "feedback_checks_passed": 12,
            "feedback_loop_verified": True,
            "previous_user_cleanup_verified": True,
            "new_user_cleanup_verified": True,
            "new_test_users_created": 0,
            "new_dag_runs_triggered": 0,
            "image_rebuilt": False,
            "database_modified_by_resume": False,
            "full_original_lifecycle_verified": False,
            "checked_at": timestamp()
        })

        save_json(REPORT, report)

        print("\n===== FEEDBACK RESUME SUMMARY =====")

        print("STATUS: PASS")
        print("RESUME_CHECKS: 7/7")
        print("FEEDBACK_CHECKS: 12/12")
        print("PREVIOUS_USER_CLEANUP: PASS")
        print("NEW_USER_CLEANUP: PASS")
        print("PERSONALIZATION_BEFORE: COLD_START")
        print("PERSONALIZATION_AFTER: BEHAVIOR_BASED")
        print("RECOMMENDATION_SCORE_BEFORE:", before_score)
        print("RECOMMENDATION_SCORE_AFTER:", after_score)
        print("SCORE_DELTA:", round(score_delta, 6))
        print("NEW_TEST_USERS_CREATED: 0")
        print("NEW_DAG_RUNS_TRIGGERED: 0")
        print("IMAGE_REBUILT: False")
        print("FULL_ORIGINAL_LIFECYCLE_VERIFIED: False")
        print("FEEDBACK_LOOP_VERIFIED: True")
        print("REPORT:", REPORT)

        print("[SUCCESS] TASK-052-06-E-03")
        print("[SUCCESS] TASK-052-06-E FUNCTIONAL COMPLETE")

    except BaseException as error:

        report.update({
            "status": "REVIEW_REQUIRED",
            "error_type": type(error).__name__,
            "checked_at": timestamp()
        })

        save_json(REPORT, report)

        print("ERROR_TYPE:", type(error).__name__)
        print("REPORT:", REPORT)

        raise


if __name__ == "__main__":
    main()
