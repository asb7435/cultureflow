import sys
import json
import time

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "tests"))

import test_container_feedback_e2e as feedback
import test_feedback_cdc_diagnostics as diagnostics

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR
    / "feedback_cdc_recovery_report.json"
)


def save_report(data):

    temporary = REPORT.with_suffix(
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

    temporary.replace(REPORT)


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def verify_run_id_contract():

    captured = []

    def fake_airflow(*args):

        assert args[0:2] == (
            "dags", "trigger"
        )

        position = args.index("--run-id")

        run_id = args[position + 1]

        captured.append(run_id)

        assert run_id.startswith(
            "manual__"
        )

        timestamp = datetime.fromisoformat(
            run_id[len("manual__"):]
            .replace("Z", "+00:00")
        )

        assert timestamp.tzinfo is not None

        internal_id = timestamp.astimezone(
            ZoneInfo("UTC")
        ).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        assert __import__("re").fullmatch(r"[0-9]{8}T[0-9]{12}Z", internal_id)

        return ""

    with patch.object(
        feedback,
        "airflow",
        side_effect=fake_airflow
    ), patch.object(
        feedback,
        "find_run",
        return_value={"state": "success"}
    ):

        feedback.run_cdc("apply")

        feedback.run_cdc("cleanup")

    assert len(captured) == 2

    assert len(set(captured)) == 2

    return {
        "valid_iso_run_ids": 2,
        "unique_run_ids": True,
        "production_dag_triggered": False
    }


def mysql_clean(state):

    return all(
        value == 0
        for value in state["mysql"].values()
    )


def downstream_clean(state):

    return (
        all(
            item["active"] == 0
            for item in state["silver"].values()
        )
        and state["gold"]["user_preferences"] == 0
    )


def main():

    started = time.monotonic()

    print("===== FEEDBACK CDC RECOVERY =====")

    previous = read_json(
        REPORT_DIR
        / "container_feedback_e2e_report.json"
    )

    assert (
        previous["status"]
        == "REVIEW_REQUIRED"
    )

    identity = previous["test_identity"]

    uid = int(identity["user_id"])

    assert uid > 0

    assert identity["email"].startswith(
        "culturelink-feedback-"
    )

    assert identity["email"].endswith(
        "@example.invalid"
    )

    assert previous["source_cleanup_verified"]

    report = {
        "task": "TASK-052-06-E-02",
        "status": "RUNNING",
        "previous_test_user_id": uid,
        "checks": {},
        "started_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    save_report(report)

    try:

        contract = verify_run_id_contract()

        report["checks"]["run_id_contract"] = contract

        print("[PASS] TC01 Run ID contract: 2/2")

        before = diagnostics.verify_user_state(uid)

        assert mysql_clean(before)

        report["previous_user_state"] = before

        print("[PASS] TC02 Previous MySQL cleanup")

        print(
            "DOWNSTREAM_STATE_BEFORE:",
            json.dumps(
                {
                    "silver": before["silver"],
                    "gold": before["gold"]
                },
                ensure_ascii=False
            )
        )

        if downstream_clean(before):

            report["recovery_cdc_required"] = False

            print(
                "[SKIP] Existing schedule already "
                "propagated deletion"
            )

        else:

            report["recovery_cdc_required"] = True

            save_report(report)

            run = feedback.run_cdc(
                "previous_cleanup_recovery"
            )

            report["recovery_cdc_run"] = run

        after = diagnostics.verify_user_state(uid)

        assert mysql_clean(after)

        assert downstream_clean(after), (
            "PREVIOUS_USER_DOWNSTREAM_NOT_CLEAN"
        )

        report["previous_user_state_after"] = after

        report["checks"]["previous_cleanup"] = True

        print("[PASS] TC03 Previous downstream cleanup")

        save_report(report)

        print("\n===== FULL FEEDBACK REGRESSION =====")

        feedback.main()

        regression = read_json(
            REPORT_DIR
            / "container_feedback_e2e_report.json"
        )

        assert regression["status"] == "PASS"

        assert regression["passed"] == 12

        assert regression["failed"] == 0

        assert regression["source_cleanup_verified"]

        assert regression["downstream_cleanup_verified"]

        assert regression["feedback_loop_verified"]

        report["checks"]["full_feedback_regression"] = True

        report["feedback_regression"] = {
            "passed": regression["passed"],
            "failed": regression["failed"],
            "source_cleanup_verified":
                regression["source_cleanup_verified"],
            "downstream_cleanup_verified":
                regression["downstream_cleanup_verified"]
        }

        print("[PASS] TC04 Full feedback regression")

        old_state = diagnostics.verify_user_state(uid)

        assert mysql_clean(old_state)

        assert downstream_clean(old_state)

        report["checks"]["previous_user_final_state"] = True

        print("[PASS] TC05 Previous user final reconciliation")

        report.update({
            "status": "PASS",
            "test_cases": 5,
            "passed": 5,
            "failed": 0,
            "root_cause": "CDC_RUN_ID_CONTRACT_MISMATCH",
            "production_dag_modified": False,
            "checkpoint_reset": False,
            "kafka_offset_reset": False,
            "image_rebuilt": False,
            "feedback_loop_verified": True,
            "duration_seconds": round(
                time.monotonic() - started,
                3
            )
        })

        save_report(report)

        print("\n===== CDC RECOVERY SUMMARY =====")
        print("STATUS: PASS")
        print("RECOVERY_CHECKS: 5/5")
        print("FEEDBACK_TESTS: 12/12")
        print("PREVIOUS_USER_CLEANUP: PASS")
        print("NEW_TEST_USER_CLEANUP: PASS")
        print("PRODUCTION_DAG_MODIFIED: False")
        print("CHECKPOINT_RESET: False")
        print("KAFKA_OFFSET_RESET: False")
        print("IMAGE_REBUILT: False")
        print("FEEDBACK_LOOP_VERIFIED: True")
        print("REPORT:", REPORT)
        print("[SUCCESS] TASK-052-06-E-02")
        print("[SUCCESS] TASK-052-06-E COMPLETE")

    except BaseException as error:

        report.update({
            "status": "REVIEW_REQUIRED",
            "error_type": type(error).__name__,
            "feedback_loop_verified": False
        })

        save_report(report)

        print("\n===== CDC RECOVERY REVIEW REQUIRED =====")
        print("ERROR_TYPE:", type(error).__name__)
        print("REPORT:", REPORT)

        raise


if __name__ == "__main__":
    main()
