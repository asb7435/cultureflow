import sys
import json
import time
import uuid
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "container_feedback_e2e_report.json"
)

CONTAINER = "cultureflow-culturelink"

AIRFLOW = "cultureflow-airflow-api-server"

DAG_ID = "cultureflow_cdc_pipeline"

TOKEN = uuid.uuid4().hex

EMAIL = (
    f"culturelink-feedback-{TOKEN}@example.invalid"
)

STATE = {
    "email": EMAIL,
    "user_id": None,
    "event_key": None
}

PROBE = r'''
import sys
import os
import json
import secrets

from auth_service import AuthService
from mysql_client import get_connection
from activity_repository import ActivityRepository
from favorite_repository import FavoriteRepository
from feature_repository import FeatureRepository
from personalized_ranker import PersonalizedRanker
from query_parser import QueryParser

mode = sys.argv[1]

state = json.loads(sys.argv[2])

email = state["email"]

user_id = state.get("user_id")

event_key = state.get("event_key")

features = FeatureRepository()

QUESTION = "서울 문화행사 추천해 줘"


def mysql_query(sql, parameters=()):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(sql, parameters)

            return cursor.fetchall()

    finally:

        connection.close()


def trino_query(sql, parameters=None):

    return features.execute(
        sql, parameters
    )


def find_test_user():

    rows = mysql_query(
        """
        SELECT user_id
        FROM auth_accounts
        WHERE email = %s
        """,
        (email,)
    )

    assert len(rows) <= 1

    if rows:
        return int(rows[0]["user_id"])

    return None


def recommendation(uid):

    parsed = QueryParser().parse(
        QUESTION,
        limit=5
    )

    result = PersonalizedRanker().recommend(
        query=parsed.semantic_query,
        filters=parsed.filters,
        user_id=uid,
        top_k=5
    )

    rows = result["results"]

    assert rows

    return {
        "personalization_mode": result.get(
            "personalization_mode"
        ),
        "retrieval_mode": result.get(
            "retrieval_mode"
        ),
        "candidate_count": result.get(
            "candidate_count"
        ),
        "results": [
            {
                key: value
                for key, value in row.items()
                if key in {
                    "event_key",
                    "title",
                    "district",
                    "category"
                }
                or "score" in key.lower()
            }
            for row in rows
        ]
    }


def create_user():

    assert find_test_user() is None

    password = (
        "Aa9!" + secrets.token_urlsafe(24)
    )

    AuthService().register(
        name="E2E 개인화 테스트",
        email=email,
        password=password
    )

    uid = find_test_user()

    assert uid is not None

    return {
        "user_id": uid,
        "created": True
    }


def baseline():

    result = recommendation(user_id)

    assert result["results"]

    target = result["results"][0]

    key = target["event_key"]

    rows = trino_query(
        """
        SELECT
            event_key,
            title,
            district,
            category,
            gold_run_id
        FROM cultureflow.gold.event_recommendation
        WHERE event_key = ?
        """,
        [key]
    )

    assert len(rows) == 1

    return {
        "event_key": key,
        "event": rows[0],
        "recommendation": result
    }


def record_activity():

    assert find_test_user() == user_id

    repository = ActivityRepository()

    favorite = FavoriteRepository()

    for _ in range(3):

        repository.record(
            user_id=user_id,
            action_type="VIEW",
            event_key=event_key
        )

    for _ in range(2):

        repository.record(
            user_id=user_id,
            action_type="CLICK",
            event_key=event_key
        )

    favorite.add_favorite(
        user_id=user_id,
        event_key=event_key
    )

    return {
        "view_requests": 3,
        "click_requests": 2,
        "favorite_requests": 1
    }


def verify_mysql():

    rows = mysql_query(
        """
        SELECT
            action_type,
            COUNT(*) AS row_count
        FROM user_events
        WHERE user_id = %s
          AND event_key = %s
        GROUP BY action_type
        """,
        (user_id, event_key)
    )

    counts = {
        row["action_type"]: int(
            row["row_count"]
        )
        for row in rows
    }

    expected = {
        "VIEW": 3,
        "CLICK": 2,
        "FAVORITE": 1
    }

    assert counts == expected

    rows = mysql_query(
        """
        SELECT COUNT(*) AS row_count
        FROM favorites
        WHERE user_id = %s
          AND event_key = %s
        """,
        (user_id, event_key)
    )

    assert int(rows[0]["row_count"]) == 1

    return {
        "activity_counts": counts,
        "active_favorites": 1
    }


def verify_silver():

    users = trino_query(
        """
        SELECT user_id, is_deleted
        FROM cultureflow.silver.app_users
        WHERE user_id = ?
        """,
        [user_id]
    )

    assert len(users) == 1

    assert not users[0]["is_deleted"]

    activities = trino_query(
        """
        SELECT
            action_type,
            COUNT(*) AS row_count
        FROM cultureflow.silver.app_user_events
        WHERE user_id = ?
          AND event_key = ?
          AND is_deleted = FALSE
        GROUP BY action_type
        """,
        [user_id, event_key]
    )

    counts = {
        row["action_type"]: int(
            row["row_count"]
        )
        for row in activities
    }

    assert counts == {
        "VIEW": 3,
        "CLICK": 2,
        "FAVORITE": 1
    }

    favorites = trino_query(
        """
        SELECT COUNT(*) AS row_count
        FROM cultureflow.silver.app_favorites
        WHERE user_id = ?
          AND event_key = ?
          AND is_deleted = FALSE
        """,
        [user_id, event_key]
    )

    assert int(favorites[0]["row_count"]) == 1

    return {
        "active_user_count": 1,
        "activity_counts": counts,
        "active_favorites": 1
    }


def verify_gold():

    events = trino_query(
        """
        SELECT district, category, gold_run_id
        FROM cultureflow.gold.event_recommendation
        WHERE event_key = ?
        """,
        [event_key]
    )

    assert len(events) == 1

    event = events[0]

    rows = trino_query(
        """
        SELECT
            preference_type,
            preference_value,
            view_count,
            click_count,
            current_favorite_count,
            interaction_count
        FROM cultureflow.gold.user_preferences
        WHERE user_id = ?
        """,
        [user_id]
    )

    expected = {}

    if event["district"]:
        expected["DISTRICT"] = event["district"]

    if event["category"]:
        expected["CATEGORY"] = event["category"]

    assert expected

    actual = {
        row["preference_type"]: row
        for row in rows
    }

    assert set(actual) == set(expected)

    for kind, value in expected.items():

        row = actual[kind]

        assert row["preference_value"] == value

        assert int(row["view_count"]) == 3

        assert int(row["click_count"]) == 2

        assert int(
            row["current_favorite_count"]
        ) == 1

    return {
        "preference_rows": rows,
        "preference_dimensions": sorted(expected),
        "gold_run_id": event["gold_run_id"]
    }


def personalized():

    user = features.get_user(user_id)

    preferences = features.get_preferences(
        user_id
    )

    assert user

    assert preferences

    result = recommendation(user_id)

    mode = result["personalization_mode"]

    assert mode

    assert "COLD" not in mode.upper()

    assert "FALLBACK" not in mode.upper()

    return {
        "user_feature_available": True,
        "preference_features_available": True,
        "recommendation": result
    }


def cleanup():

    uid = find_test_user()

    if uid is None:

        return {
            "user_id": user_id,
            "deleted_users": 0,
            "source_account_remaining": 0
        }

    if user_id is not None:

        assert uid == user_id

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            for table in (
                "user_events",
                "favorites"
            ):

                cursor.execute(
                    f"DELETE FROM `{table}` "
                    "WHERE user_id = %s",
                    (uid,)
                )

            cursor.execute(
                """
                DELETE FROM auth_accounts
                WHERE email = %s
                  AND user_id = %s
                """,
                (email, uid)
            )

            assert cursor.rowcount == 1

            cursor.execute(
                """
                DELETE FROM users
                WHERE user_id = %s
                """,
                (uid,)
            )

            assert cursor.rowcount == 1

        connection.commit()

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()

    for table in (
        "users",
        "auth_accounts",
        "favorites",
        "user_events"
    ):

        rows = mysql_query(
            f"SELECT COUNT(*) AS row_count "
            f"FROM `{table}` WHERE user_id = %s",
            (uid,)
        )

        assert int(rows[0]["row_count"]) == 0

    return {
        "user_id": uid,
        "deleted_users": 1,
        "source_account_remaining": 0,
        "source_data_cleanup_verified": True
    }


def verify_cleanup():

    assert user_id is not None

    counts = {}

    for table in (
        "app_users",
        "app_favorites",
        "app_user_events"
    ):

        rows = trino_query(
            f"SELECT COUNT(*) AS row_count "
            f"FROM cultureflow.silver.{table} "
            "WHERE user_id = ? "
            "AND is_deleted = FALSE",
            [user_id]
        )

        counts[table] = int(
            rows[0]["row_count"]
        )

    assert all(
        value == 0 for value in counts.values()
    )

    rows = trino_query(
        """
        SELECT COUNT(*) AS row_count
        FROM cultureflow.gold.user_preferences
        WHERE user_id = ?
        """,
        [user_id]
    )

    assert int(rows[0]["row_count"]) == 0

    return {
        "remaining_active_silver_rows": counts,
        "remaining_gold_preferences": 0
    }


handlers = {
    "create": create_user,
    "baseline": baseline,
    "activity": record_activity,
    "mysql": verify_mysql,
    "silver": verify_silver,
    "gold": verify_gold,
    "personalized": personalized,
    "cleanup": cleanup,
    "verify_cleanup": verify_cleanup
}

assert os.getuid() == 10001

assert email.startswith(
    "culturelink-feedback-"
)

assert email.endswith(
    "@example.invalid"
)

try:

    result = handlers[mode]()

    print(
        "FINAL_RESULT:",
        json.dumps({
            "status": "PASS",
            "data": result
        }, ensure_ascii=False, default=str),
        flush=True
    )

except Exception as error:

    print(
        "FINAL_RESULT:",
        json.dumps({
            "status": "FAIL",
            "error_type": type(error).__name__
        }),
        flush=True
    )

    sys.exit(1)
'''


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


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


def read_report(name):

    data = json.loads(
        (REPORT_DIR / name).read_text(
            encoding="utf-8"
        )
    )

    assert data["status"] == "PASS"

    return data


def command(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            "COMMAND_FAILED"
        )

    return result.stdout.strip()


def probe(mode):

    result = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", PROBE,
            mode,
            json.dumps(STATE)
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180
    )

    lines = [
        line
        for line in result.stdout.splitlines()
        if line.startswith("FINAL_RESULT:")
    ]

    if not lines:

        raise RuntimeError(
            "CONTAINER_PROBE_INCOMPLETE"
        )

    payload = json.loads(
        lines[-1].split(
            "FINAL_RESULT:", 1
        )[1]
    )

    if payload["status"] != "PASS":

        raise RuntimeError(
            mode + ":" + payload["error_type"]
        )

    assert result.returncode == 0

    return payload["data"]


def airflow(*args):

    return command(
        "docker", "exec",
        AIRFLOW,
        "airflow",
        *args
    )


def list_runs():

    output = airflow(
        "dags", "list-runs",
        DAG_ID,
        "-o", "json"
    )

    rows = json.loads(output)

    assert isinstance(rows, list)

    return rows


def find_run(run_id):

    for row in list_runs():

        current = (
            row.get("run_id")
            or row.get("dag_run_id")
        )

        if current == run_id:

            return row

    return None


def run_cdc(phase):

    # CDC Run ID contract V2

    run_id = (
        "manual__"
        + datetime.now(
            ZoneInfo("UTC")
        ).isoformat(timespec="microseconds")
    )

    assert datetime.fromisoformat(
        run_id[len("manual__"):]
    ).tzinfo is not None

    print(
        "CDC_PHASE:", phase,
        "| RUN_ID:", run_id,
        flush=True
    )

    airflow(
        "dags", "trigger",
        "--run-id", run_id,
        DAG_ID
    )

    started = time.monotonic()

    previous_state = None

    while time.monotonic() - started < 1800:

        row = find_run(run_id)

        if row is not None:

            state = str(
                row.get("state", "")
            ).lower()

            if state != previous_state:

                print(
                    "CDC_STATE:", state,
                    "| PHASE:", phase,
                    flush=True
                )

                previous_state = state

            if state == "success":

                return {
                    "run_id": run_id,
                    "status": "SUCCESS",
                    "duration_seconds": round(
                        time.monotonic() - started,
                        3
                    )
                }

            if state in {
                "failed",
                "upstream_failed"
            }:

                raise RuntimeError(
                    "CDC_DAG_FAILED"
                )

        time.sleep(15)

    raise TimeoutError(
        "CDC_DAG_TIMEOUT"
    )


def main():

    started = time.monotonic()

    results = []

    evidence = {}

    report = {
        "task": "TASK-052-06-E",
        "status": "RUNNING",
        "test_identity": STATE.copy(),
        "results": results,
        "evidence": evidence,
        "started_at": timestamp()
    }

    save_json(REPORT, report)

    print("===== CONTAINER FEEDBACK LOOP E2E =====")

    def test(number, name, function):

        label = f"TC{number:02d}"

        try:

            data = function()

            evidence[label] = data or {}

            results.append({
                "id": label,
                "name": name,
                "status": "PASS"
            })

            print(
                "[PASS]", label, name,
                "|",
                json.dumps(
                    data or {},
                    ensure_ascii=False,
                    default=str
                ),
                flush=True
            )

            return data

        except Exception as error:

            results.append({
                "id": label,
                "name": name,
                "status": "FAIL",
                "error_type": type(error).__name__
            })

            print(
                "[FAIL]", label, name,
                "| ERROR:", type(error).__name__,
                flush=True
            )

            return None

        finally:

            report["test_identity"] = STATE.copy()

            save_json(REPORT, report)

    before = deployment.inspect_runtime()

    initial = deployment.inspect_container(
        CONTAINER
    )

    def preflight():

        temporal = read_report(
            "temporal_v2_deployment_report.json"
        )

        auth = read_report(
            "container_auth_e2e_report.json"
        )

        chat = read_report(
            "container_chat_favorite_e2e_report.json"
        )

        assert temporal["new_container_id"] == (
            initial["Id"]
        )

        assert auth["container_id"] == initial["Id"]

        assert chat["container_id"] == initial["Id"]

        assert auth["passed"] == 12

        assert chat["passed"] == 16

        assert chat["test_data_cleanup_verified"]

        assert len(before) == 19

        assert initial["State"]["Health"]["Status"] == (
            "healthy"
        )

        # Confirm that the CDC DAG is accessible
        # before creating synthetic data.

        list_runs()

        return {
            "runtime_services": 19,
            "cdc_dag_accessible": True
        }

    def create():

        result = probe("create")

        STATE["user_id"] = result["user_id"]

        return {
            "synthetic_user_created": True
        }

    def baseline():

        result = probe("baseline")

        STATE["event_key"] = result["event_key"]

        return result

    def personalized():

        result = probe("personalized")

        baseline_result = evidence[
            "TC03"
        ]["recommendation"]

        updated = result["recommendation"]

        assert (
            baseline_result["personalization_mode"]
            != updated["personalization_mode"]
        )

        key = STATE["event_key"]

        def rank_of(rows):

            return next(
                (
                    index
                    for index, row in enumerate(
                        rows, 1
                    )
                    if row["event_key"] == key
                ),
                None
            )

        result.update({
            "before_mode": baseline_result[
                "personalization_mode"
            ],
            "after_mode": updated[
                "personalization_mode"
            ],
            "target_rank_before": rank_of(
                baseline_result["results"]
            ),
            "target_rank_after": rank_of(
                updated["results"]
            ),
            "mode_transition_verified": True
        })

        return result

    creation_attempted = False

    try:

        assert test(
            1, "Deployment and CDC readiness",
            preflight
        ) is not None

        creation_attempted = True

        assert test(
            2, "Synthetic user creation",
            create
        ) is not None

        assert test(
            3, "Baseline recommendation",
            baseline
        ) is not None

        assert test(
            4, "Container activity generation",
            lambda: probe("activity")
        ) is not None

        assert test(
            5, "MySQL activity reconciliation",
            lambda: probe("mysql")
        ) is not None

        assert test(
            6, "CDC pipeline execution",
            lambda: run_cdc("apply")
        ) is not None

        assert test(
            7, "Silver current state",
            lambda: probe("silver")
        ) is not None

        assert test(
            8, "Gold preference aggregation",
            lambda: probe("gold")
        ) is not None

        assert test(
            9, "Personalized recommendation",
            personalized
        ) is not None

    except Exception:

        print(
            "MAIN_VALIDATION_INCOMPLETE",
            flush=True
        )

    finally:

        if creation_attempted:

            def cleanup_source():

                result = probe("cleanup")

                if result.get("user_id") is not None:

                    STATE["user_id"] = result["user_id"]

                return result

            cleanup_result = test(
                10, "Synthetic MySQL data cleanup",
                cleanup_source
            )

            if (
                cleanup_result is not None
                and STATE["user_id"] is not None
            ):

                def cleanup_downstream():

                    run = run_cdc("cleanup")

                    data = probe("verify_cleanup")

                    return {
                        "cdc_run": run,
                        **data
                    }

                test(
                    11,
                    "CDC deletion propagation",
                    cleanup_downstream
                )

        def stability():

            after = deployment.inspect_runtime()

            current = deployment.inspect_container(
                CONTAINER
            )

            assert before == after

            assert current["Id"] == initial["Id"]

            assert current["Image"] == initial["Image"]

            assert not current["State"]["OOMKilled"]

            assert current["State"]["Health"]["Status"] == (
                "healthy"
            )

            return {
                "runtime_services": len(after),
                "infrastructure_unchanged": True,
                "oom_killed": False,
                "restart_count": current[
                    "RestartCount"
                ]
            }

        test(
            12, "Container stability",
            stability
        )

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = sum(
        row["status"] == "FAIL"
        for row in results
    )

    executed = {
        row["id"]
        for row in results
    }

    skipped = [
        f"TC{number:02d}"
        for number in range(1, 13)
        if f"TC{number:02d}" not in executed
    ]

    status = (
        "PASS"
        if passed == 12 and failed == 0
        else "REVIEW_REQUIRED"
    )

    report.update({
        "status": status,
        "test_cases": 12,
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "synthetic_test_data_only": True,
        "image_rebuilt": False,
        "passwords_logged": False,
        "source_cleanup_verified": any(
            row["id"] == "TC10"
            and row["status"] == "PASS"
            for row in results
        ),
        "downstream_cleanup_verified": any(
            row["id"] == "TC11"
            and row["status"] == "PASS"
            for row in results
        ),
        "feedback_loop_verified": (
            status == "PASS"
        ),
        "browser_ui_verified": False,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": timestamp()
    })

    save_json(REPORT, report)

    print("\n===== CONTAINER FEEDBACK E2E SUMMARY =====")

    print("STATUS:", status)
    print("TEST_CASES: 12")
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("SKIPPED:", skipped)

    if "TC09" in evidence:

        item = evidence["TC09"]

        print(
            "PERSONALIZATION_BEFORE:",
            item["before_mode"]
        )

        print(
            "PERSONALIZATION_AFTER:",
            item["after_mode"]
        )

        print(
            "TARGET_RANK_BEFORE:",
            item["target_rank_before"]
        )

        print(
            "TARGET_RANK_AFTER:",
            item["target_rank_after"]
        )

    print(
        "SOURCE_CLEANUP:",
        report["source_cleanup_verified"]
    )

    print(
        "DOWNSTREAM_CLEANUP:",
        report["downstream_cleanup_verified"]
    )

    print(
        "FEEDBACK_LOOP_VERIFIED:",
        report["feedback_loop_verified"]
    )

    print("IMAGE_REBUILT: False")

    print(
        "DURATION_SECONDS:",
        report["duration_seconds"]
    )

    print("REPORT:", REPORT)

    if status != "PASS":

        raise SystemExit(
            "FEEDBACK_E2E_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-06-E")


if __name__ == "__main__":
    main()
