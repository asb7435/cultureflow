import sys
import json
import time
import math

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

from mysql_client import transaction
from feature_repository import FeatureRepository

from test_service_lakehouse_cdc import (
    expected_engagement,
    actual_engagement,
    validate_daily_activity
)


REPORT_DIR = ROOT / "docs/profiling"

REPORT_PATH = (
    REPORT_DIR
    / "personalization_feedback_report.json"
)

FEATURES = FeatureRepository()

TIMEOUT_SECONDS = 1200

POLL_SECONDS = 30


def trino(sql, params=None):

    return FEATURES.execute(
        sql,
        params or []
    )


def mysql(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)

            return list(cursor.fetchall())


def scalar(sql, params=None):

    rows = trino(sql, params)

    assert len(rows) == 1

    assert len(rows[0]) == 1

    return next(iter(rows[0].values()))


def close(left, right):

    return math.isclose(
        float(left),
        float(right),
        rel_tol=1e-6,
        abs_tol=1e-6
    )


def validate_rankings(rows):

    assert rows

    keys = [
        row["event_key"]
        for row in rows
    ]

    assert len(keys) == len(set(keys))

    for rank, row in enumerate(
        rows,
        start=1
    ):

        assert row["rank"] == rank

        semantic = row["semantic_score"]

        preference = row["preference_score"]

        engagement = row["engagement_score"]

        assert 0 <= semantic <= 1

        assert 0 <= preference <= 1

        assert 0 <= engagement <= 1

        expected = (
            0.7 * semantic
            + 0.2 * preference
            + 0.1 * engagement
        )

        assert close(
            expected,
            row["recommendation_score"]
        )

    scores = [
        row["recommendation_score"]
        for row in rows
    ]

    assert scores == sorted(
        scores,
        reverse=True
    )


def target_row(rows, event_key):

    matches = [
        row for row in rows

        if row["event_key"] == event_key
    ]

    assert len(matches) == 1

    return matches[0]


def cleanup_status(user_id):

    users = trino(
        """
        SELECT
            is_deleted,
            last_operation
        FROM cultureflow.silver.app_users
        WHERE user_id = ?
        """,
        [user_id]
    )

    activities = trino(
        """
        SELECT
            activity_id,
            action_type,
            is_deleted,
            last_operation
        FROM cultureflow.silver.app_user_events
        WHERE user_id = ?
        """,
        [user_id]
    )

    favorites = trino(
        """
        SELECT
            favorite_id,
            event_key,
            is_deleted,
            last_operation
        FROM cultureflow.silver.app_favorites
        WHERE user_id = ?
        """,
        [user_id]
    )

    preferences = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.gold.user_preferences
        WHERE user_id = ?
        """,
        [user_id]
    )

    user_deleted = (
        len(users) == 1
        and users[0]["is_deleted"] is True
        and users[0]["last_operation"] == "DELETE"
    )

    activity_deleted = (
        len(activities) == 5
        and all(
            row["is_deleted"] is True
            and row["last_operation"] == "DELETE"
            for row in activities
        )
    )

    favorite_deleted = (
        len(favorites) == 1
        and all(
            row["is_deleted"] is True
            and row["last_operation"] == "DELETE"
            for row in favorites
        )
    )

    engagement_match = (
        expected_engagement()
        == actual_engagement()
    )

    daily = validate_daily_activity()

    daily_match = (
        daily["missing_count"] == 0
        and daily["unexpected_count"] == 0
    )

    return {
        "user_deleted": user_deleted,

        "activity_deleted": activity_deleted,

        "favorite_deleted": favorite_deleted,

        "preferences_removed": preferences == 0,

        "engagement_match": engagement_match,

        "daily_match": daily_match
    }


def wait_for_cleanup(user_id):

    started = time.monotonic()

    deadline = (
        started
        + TIMEOUT_SECONDS
    )

    while True:

        status = cleanup_status(user_id)

        if all(status.values()):

            return (
                status,
                round(
                    time.monotonic() - started,
                    3
                )
            )

        print(
            "[CLEANUP STATUS]",
            json.dumps(status),
            flush=True
        )

        if time.monotonic() >= deadline:

            raise TimeoutError(
                "CDC_CLEANUP_NOT_READY"
            )

        time.sleep(POLL_SECONDS)


def main():

    started = time.monotonic()

    # TC01: 실제 실험 리포트 확인

    assert REPORT_PATH.is_file()

    report = json.loads(
        REPORT_PATH.read_text(
            encoding="utf-8"
        )
    )

    user_id = report["test_user_id"]

    event_key = report["target_event"]

    print("TEST_USER_ID:", user_id)

    print("TARGET_EVENT:", event_key)

    assert user_id == 48

    assert event_key == "SEOUL_160249"

    print("[PASS] TC01 Feedback report available")

    # TC02: 개인화 상태 전환 검증

    assert report["before_mode"] == (
        "PROFILE_BASED"
    )

    assert report["after_mode"] == (
        "BEHAVIOR_BASED"
    )

    assert report["source_activity_count"] == 5

    print("[PASS] TC02 Personalization transition")

    # TC03: 점수 공식 및 순위 검증

    validate_rankings(report["before"])

    validate_rankings(report["after"])

    validate_rankings(report["guest_control"])

    print("[PASS] TC03 Ranking score reconciliation")

    # TC04: 개인화 점수 기여분 확인

    before = target_row(
        report["before"],
        event_key
    )

    after = target_row(
        report["after"],
        event_key
    )

    assert close(
        before["semantic_score"],
        after["semantic_score"]
    )

    assert close(
        before["preference_score"],
        0.0
    )

    assert close(
        after["preference_score"],
        1.0
    )

    score_delta = (
        after["recommendation_score"]
        - before["recommendation_score"]
    )

    preference_delta = (
        0.2 * (
            after["preference_score"]
            - before["preference_score"]
        )
    )

    engagement_delta = (
        0.1 * (
            after["engagement_score"]
            - before["engagement_score"]
        )
    )

    assert close(
        score_delta,
        report["target_score_delta"]
    )

    assert close(
        score_delta,
        preference_delta + engagement_delta
    )

    assert close(
        preference_delta,
        report["preference_contribution"]
    )

    print("[PASS] TC04 Personalization contribution")

    # TC05: 실제 추천 목록 변경 검증

    before_keys = {
        row["event_key"]
        for row in report["before"]
    }

    after_keys = {
        row["event_key"]
        for row in report["after"]
    }

    entered = sorted(
        after_keys - before_keys
    )

    exited = sorted(
        before_keys - after_keys
    )

    assert entered

    assert exited

    print("[PASS] TC05 Recommendation reranking")

    print("ENTERED_TOP_K:", entered)

    print("EXITED_TOP_K:", exited)

    # TC06: 게스트에게 개인 선호도 미적용

    assert all(
        row["preference_score"] == 0.0
        for row in report["guest_control"]
    )

    print("[PASS] TC06 Guest preference isolation")

    # TC07: MySQL 합성 데이터 삭제 확인

    for table in (
        "users",
        "auth_accounts",
        "favorites",
        "user_events",
        "conversations"
    ):

        rows = mysql(
            f"""
            SELECT COUNT(*) AS cnt
            FROM {table}
            WHERE user_id = %s
            """,
            (user_id,)
        )

        assert rows[0]["cnt"] == 0, table

    print("[PASS] TC07 Source data cleanup")

    # TC08: CDC 삭제 전파 및 Gold 갱신

    status, observation_seconds = (
        wait_for_cleanup(user_id)
    )

    assert status["user_deleted"]

    assert status["activity_deleted"]

    assert status["favorite_deleted"]

    print("[PASS] TC08 Silver deletion propagation")

    print(
        "CLEANUP_OBSERVATION_SECONDS:",
        observation_seconds
    )

    # TC09: 삭제된 사용자 개인화 피처 제거

    assert status["preferences_removed"]

    print("[PASS] TC09 User preference cleanup")

    # TC10: Gold 행사 인기도 정합성

    assert status["engagement_match"]

    engagement = actual_engagement()

    print("[PASS] TC10 Engagement reconciliation")

    print(
        "CURRENT_ENGAGEMENT:",
        json.dumps(
            engagement,
            default=str
        )
    )

    # TC11: Gold 일별 행동 통계 정합성

    assert status["daily_match"]

    print("[PASS] TC11 Daily activity reconciliation")

    # TC12: TASK-045 이전 단계 증적 확인

    evidence = {
        "045-01": (
            "activity_repository_test.txt",
            "[SUCCESS] TASK-045-01"
        ),

        "045-02": (
            "activity_tracking_ui_test.txt",
            "[SUCCESS] TASK-045-02"
        ),

        "045-03": (
            "service_kafka_cdc_test.txt",
            "[SUCCESS] Service to Kafka CDC"
        ),

        "045-04": (
            "service_lakehouse_cdc_test.txt",
            "[SUCCESS] TASK-045-04"
        ),

        "045-05": (
            "personalization_feedback_test.txt",
            "[SUCCESS] TASK-045-05"
        )
    }

    evidence_results = {}

    for task, (filename, marker) in evidence.items():

        path = REPORT_DIR / filename

        assert path.is_file(), filename

        content = path.read_text(
            encoding="utf-8"
        )

        assert marker in content, task

        evidence_results[task] = {
            "status": "PASS",
            "evidence": filename
        }

    print("[PASS] TC12 Previous task evidence")

    evidence_results["045-06"] = {
        "status": "PASS",
        "evidence": "feedback_loop_final_test.txt"
    }

    # 최종 통합 검증 리포트

    summary = {
        "task_id": "TASK-045",

        "status": "PASS",

        "test_cases": 12,

        "passed": 12,

        "failed": 0,

        "feedback_loop": [
            "Streamlit",
            "MySQL",
            "Debezium",
            "Kafka",
            "Iceberg Bronze",
            "Iceberg Silver",
            "Iceberg Gold",
            "Trino",
            "PersonalizedRanker"
        ],

        "test_user_id": user_id,

        "target_event": event_key,

        "before_mode": report["before_mode"],

        "after_mode": report["after_mode"],

        "before_score":
            before["recommendation_score"],

        "after_score":
            after["recommendation_score"],

        "score_delta": score_delta,

        "preference_contribution":
            preference_delta,

        "engagement_contribution":
            engagement_delta,

        "entered_top_k": entered,

        "exited_top_k": exited,

        "cleanup_status": status,

        "cleanup_observation_seconds":
            observation_seconds,

        "task_evidence": evidence_results,

        "validated_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    output = (
        REPORT_DIR
        / "feedback_loop_final_report.json"
    )

    output.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    print("\n===== FEEDBACK LOOP FINAL SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("SCORE_RECONCILIATION: PASS")
    print("PERSONALIZATION_TRANSITION: PASS")
    print("RECOMMENDATION_RERANKING: PASS")
    print("SOURCE_CLEANUP: PASS")
    print("SILVER_CLEANUP: PASS")
    print("GOLD_CLEANUP: PASS")
    print("PREVIOUS_TASK_EVIDENCE: PASS")

    print(
        "TOTAL_DURATION_SECONDS:",
        round(
            time.monotonic() - started,
            3
        )
    )

    print("REPORT:", output)

    print("[SUCCESS] Feedback loop final validation")


if __name__ == "__main__":

    main()
