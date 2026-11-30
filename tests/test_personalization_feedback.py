import os
import sys
import time
import json
import secrets
import inspect

from pathlib import Path
from uuid import uuid4
from datetime import datetime
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

import personalized_ranker

from query_parser import QueryParser
from rag_chain import RagChain
from feature_repository import FeatureRepository
from secure_auth_service import SecureAuthService
from favorite_repository import FavoriteRepository

from test_activity_repository import read_actions
from test_activity_tracking_ui import click_action
from test_favorite_persistence_ui import (
    search,
    click_favorite
)

from test_chat_persistence_ui import (
    create_app,
    login,
    logout
)

from test_favorite_service import cleanup


QUESTION = "서울에서 볼 수 있는 전시 추천해줘"

TIMEOUT_SECONDS = 1200

POLL_SECONDS = 30

FEATURES = FeatureRepository()


def create_ranker():

    candidates = [
        cls
        for _, cls in inspect.getmembers(
            personalized_ranker,
            inspect.isclass
        )
        if cls.__module__ == personalized_ranker.__name__
        and callable(
            getattr(cls, "recommend", None)
        )
    ]

    assert len(candidates) == 1, [
        cls.__name__ for cls in candidates
    ]

    print(
        "RANKER_CLASS:",
        candidates[0].__name__
    )

    return candidates[0]()


def trino(sql, params=None):

    return FEATURES.execute(
        sql,
        params or []
    )


def wait_until(label, condition):

    deadline = (
        time.monotonic()
        + TIMEOUT_SECONDS
    )

    started = time.monotonic()

    while True:

        result = condition()

        if result:

            elapsed = round(
                time.monotonic() - started,
                3
            )

            print(
                f"{label}_OBSERVATION_SECONDS:",
                elapsed
            )

            return result

        if time.monotonic() >= deadline:

            raise TimeoutError(
                f"{label}_NOT_READY"
            )

        print(
            "[CDC STATUS]",
            label,
            "| ELAPSED:",
            round(
                time.monotonic() - started,
                1
            ),
            flush=True
        )

        time.sleep(POLL_SECONDS)


def user_ready(user_id):

    rows = trino(
        """
        SELECT user_id
        FROM cultureflow.silver.app_users
        WHERE user_id = ?
          AND NOT is_deleted
          AND is_active = TRUE
        """,
        [user_id]
    )

    return len(rows) == 1


def get_preferences(user_id):

    return trino(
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
        ORDER BY preference_type
        """,
        [user_id]
    )


def get_silver_actions(user_id):

    return trino(
        """
        SELECT
            activity_id,
            action_type,
            event_key,
            search_query
        FROM cultureflow.silver.app_user_events
        WHERE user_id = ?
          AND NOT is_deleted
        ORDER BY activity_id
        """,
        [user_id]
    )


def get_silver_favorites(user_id):

    return trino(
        """
        SELECT
            favorite_id,
            event_key
        FROM cultureflow.silver.app_favorites
        WHERE user_id = ?
          AND NOT is_deleted
        """,
        [user_id]
    )


def get_engagement(event_key):

    rows = trino(
        """
        SELECT
            event_key,
            view_count,
            click_count,
            current_favorite_count,
            unique_engaged_users,
            total_engagement_actions
        FROM cultureflow.gold.event_engagement
        WHERE event_key = ?
        """,
        [event_key]
    )

    assert len(rows) == 1

    return rows[0]


def read_rankings(
    ranker,
    parsed,
    user_id
):

    result = ranker.recommend(
        query=parsed.semantic_query,
        filters=parsed.filters,
        user_id=user_id,
        top_k=5
    )

    assert result["retrieval_mode"] == (
        "HYBRID"
    ), result.get("retrieval_mode")

    assert result["results"]

    return result


def summarize_rankings(result):

    return [
        {
            "event_key": row["event_key"],
            "title": row["title"],

            "rank": int(
                row["recommendation_rank"]
            ),

            "semantic_score": float(
                row["normalized_semantic_score"]
            ),

            "preference_score": float(
                row["preference_score"]
            ),

            "engagement_score": float(
                row["engagement_score"]
            ),

            "recommendation_score": float(
                row["recommendation_score"]
            ),

            "reasons": row.get(
                "recommendation_reasons",
                []
            )
        }

        for row in result["results"]
    ]


def find_target(rows, event_key):

    return next(
        (
            row for row in rows
            if row["event_key"] == event_key
        ),
        None
    )


def feedback_ready(
    user_id,
    event_key,
    expected_ids
):

    rows = get_silver_actions(user_id)

    actual_ids = {
        int(row["activity_id"])
        for row in rows
    }

    if actual_ids != expected_ids:

        return None

    favorites = get_silver_favorites(
        user_id
    )

    if len(favorites) != 1:

        return None

    if favorites[0]["event_key"] != event_key:

        return None

    preferences = get_preferences(user_id)

    if not preferences:

        return None

    # 하나의 행사에서 발생한
    # VIEW 1건, CLICK 1건, FAVORITE 1건

    for row in preferences:

        if (
            row["view_count"] != 1
            or row["click_count"] != 1
            or row["current_favorite_count"] != 1
            or row["interaction_count"] != 3
        ):

            return None

    engagement = get_engagement(event_key)

    if (
        engagement["view_count"] < 1
        or engagement["click_count"] < 1
        or engagement["current_favorite_count"] < 1
    ):

        return None

    return {
        "actions": rows,
        "favorites": favorites,
        "preferences": preferences,
        "engagement": engagement
    }


def verify_score_formula(rows):

    for row in rows:

        expected = (
            0.7 * row["semantic_score"]
            + 0.2 * row["preference_score"]
            + 0.1 * row["engagement_score"]
        )

        assert abs(
            expected
            - row["recommendation_score"]
        ) < 0.00001, row["event_key"]


def print_rankings(label, rows):

    print(f"\n===== {label} =====")

    for row in rows:

        print(
            "RANK:", row["rank"],
            "| EVENT:", row["event_key"],
            "| SEMANTIC:",
            round(row["semantic_score"], 6),
            "| PREFERENCE:",
            round(row["preference_score"], 6),
            "| ENGAGEMENT:",
            round(row["engagement_score"], 6),
            "| SCORE:",
            round(row["recommendation_score"], 6)
        )


def main():

    started = time.monotonic()

    account = None

    previous_tracking = os.environ.get(
        "CULTURELINK_ACTIVITY_TRACKING"
    )

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(12)

    report = {}

    try:

        # TC01: 실제 추천 엔진 및 검색 조건

        ranker = create_ranker()

        parsed = QueryParser().parse(
            QUESTION,
            limit=5
        )

        print("[PASS] TC01 Ranking engine ready")

        # TC02: 합성 계정 생성

        account = SecureAuthService().register(
            f"FEEDBACK_{token}",
            f"{token}@example.invalid",
            password
        )

        user_id = account["user_id"]

        print("TEST_USER_ID:", user_id)

        assert not read_actions(user_id)

        assert not FavoriteRepository().list_favorites(
            user_id
        )

        print("[PASS] TC02 New user baseline")

        # 사용자 정보가 Silver에 도착한 이후
        # Cold Start 기준 점수를 측정한다.

        wait_until(
            "USER_PROFILE",
            lambda: user_ready(user_id)
        )

        assert not get_preferences(user_id)

        # TC03: 행동 발생 전 추천 결과

        before = read_rankings(
            ranker,
            parsed,
            user_id
        )

        before_rows = summarize_rankings(
            before
        )

        assert (
            before["personalization_mode"]
            == "PROFILE_BASED"
        ), before["personalization_mode"]

        assert all(
            row["preference_score"] == 0
            for row in before_rows
        )

        verify_score_formula(before_rows)

        print("[PASS] TC03 Profile based baseline")

        print_rankings(
            "BEFORE PERSONALIZATION",
            before_rows
        )

        # TC04: 실제 RAG 결과 확보

        response = RagChain().answer(
            QUESTION,
            user_id=user_id,
            top_k=1
        )

        assert response["status"] == "SUCCESS"

        assert len(response["sources"]) == 1

        source = response["sources"][0]

        event_key = source["event_key"]

        assert source.get("source_url")

        before_target = find_target(
            before_rows,
            event_key
        )

        assert before_target is not None, (
            "RAG target absent from baseline top 5"
        )

        engagement_before = get_engagement(
            event_key
        )

        print("TARGET_EVENT:", event_key)

        print("[PASS] TC04 Real recommendation target")

        # TC05: 실제 서비스 조작으로 행동 생성

        os.environ[
            "CULTURELINK_ACTIVITY_TRACKING"
        ] = "1"

        app = create_app()

        login(
            app,
            account["email"],
            password
        )

        search(app, response)

        click_action(
            app,
            "activity_view_"
        )

        click_action(
            app,
            "activity_click_"
        )

        click_favorite(
            app,
            event_key
        )

        assert FavoriteRepository().is_favorite(
            user_id,
            event_key
        )

        source_actions = read_actions(user_id)

        assert [
            row["action_type"]
            for row in source_actions
        ] == [
            "SEARCH",
            "RECOMMEND",
            "VIEW",
            "CLICK",
            "FAVORITE"
        ]

        assert all(
            row["search_query"] is None
            for row in source_actions
        )

        expected_ids = {
            row["activity_id"]
            for row in source_actions
        }

        print("[PASS] TC05 Service feedback capture")
        print("SOURCE_ACTIVITY_COUNT:", len(source_actions))

        # TC06: 기존 Airflow CDC를 통한
        # Silver 및 Gold 갱신 확인

        feedback = wait_until(
            "FEEDBACK_FEATURES",
            lambda: feedback_ready(
                user_id,
                event_key,
                expected_ids
            )
        )

        print("[PASS] TC06 CDC feature propagation")

        # TC07: MySQL과 Silver 행동 전수 대조

        expected = {
            row["activity_id"]: (
                row["action_type"],
                row["event_key"],
                row["search_query"]
            )
            for row in source_actions
        }

        actual = {
            int(row["activity_id"]): (
                row["action_type"],
                row["event_key"],
                row["search_query"]
            )
            for row in feedback["actions"]
        }

        assert actual == expected

        print("[PASS] TC07 Source Silver reconciliation")

        # TC08: 사용자 선호도 피처 검증

        preferences = feedback["preferences"]

        dimensions = {
            row["preference_type"]:
                row["preference_value"]
            for row in preferences
        }

        if source.get("district"):

            assert dimensions.get("DISTRICT") == (
                source["district"]
            )

        if source.get("category"):

            assert dimensions.get("CATEGORY") == (
                source["category"]
            )

        assert dimensions

        print("[PASS] TC08 User preference features")

        print(
            "PREFERENCES:",
            json.dumps(
                preferences,
                ensure_ascii=False,
                default=str
            )
        )

        # TC09: 행사 인기도 피처 확인

        engagement_after = feedback[
            "engagement"
        ]

        for metric in (
            "view_count",
            "click_count",
            "current_favorite_count",
            "unique_engaged_users"
        ):

            print(
                metric.upper(),
                "| BEFORE:",
                engagement_before[metric],
                "| AFTER:",
                engagement_after[metric]
            )

        # 전체 행사 집계에는 다른 사용자의
        # 행동이 포함될 수 있으므로 정확히
        # 1씩 증가해야 한다고 가정하지 않는다.

        print("[PASS] TC09 Engagement features available")

        # TC10: 동일 사용자·동일 검색어 재추천

        after = read_rankings(
            ranker,
            parsed,
            user_id
        )

        after_rows = summarize_rankings(
            after
        )

        assert (
            after["personalization_mode"]
            == "BEHAVIOR_BASED"
        ), after["personalization_mode"]

        verify_score_formula(after_rows)

        print("[PASS] TC10 Behavior based ranking")

        print_rankings(
            "AFTER PERSONALIZATION",
            after_rows
        )

        # TC11: 개인화 대상 행사 점수 비교

        after_target = find_target(
            after_rows,
            event_key
        )

        assert after_target is not None

        assert after_target["preference_score"] > (
            before_target["preference_score"]
        )

        assert (
            "USER_PREFERENCE_MATCH"
            in after_target["reasons"]
        )

        print("[PASS] TC11 Preference score reflected")

        # TC12: 게스트 대조군으로 개인화 기여분 확인

        control = read_rankings(
            ranker,
            parsed,
            None
        )

        control_rows = summarize_rankings(
            control
        )

        assert (
            control["personalization_mode"]
            == "COLD_START"
        ), control["personalization_mode"]


        assert all(
            row["preference_score"] == 0
            for row in control_rows
        )

        verify_score_formula(control_rows)

        print("[PASS] TC12 Guest control isolation")

        preference_contribution = (
            0.2 * after_target["preference_score"]
        )

        score_delta = (
            after_target["recommendation_score"]
            - before_target["recommendation_score"]
        )

        rank_delta = (
            before_target["rank"]
            - after_target["rank"]
        )

        print("\n===== PERSONALIZATION COMPARISON =====")

        print("TARGET_EVENT:", event_key)

        print(
            "BEFORE_MODE:",
            before["personalization_mode"]
        )

        print(
            "AFTER_MODE:",
            after["personalization_mode"]
        )

        print(
            "BEFORE_RANK:",
            before_target["rank"]
        )

        print(
            "AFTER_RANK:",
            after_target["rank"]
        )

        print(
            "RANK_IMPROVEMENT:",
            rank_delta
        )

        print(
            "BEFORE_PREFERENCE_SCORE:",
            before_target["preference_score"]
        )

        print(
            "AFTER_PREFERENCE_SCORE:",
            after_target["preference_score"]
        )

        print(
            "BEFORE_TOTAL_SCORE:",
            round(
                before_target["recommendation_score"],
                6
            )
        )

        print(
            "AFTER_TOTAL_SCORE:",
            round(
                after_target["recommendation_score"],
                6
            )
        )

        print(
            "TOTAL_SCORE_DELTA:",
            round(score_delta, 6)
        )

        print(
            "PERSONALIZATION_CONTRIBUTION:",
            round(preference_contribution, 6)
        )

        # 순위 상승을 강제하지 않는다.
        # 기존 1위 행사라면 순위를 유지할 수 있다.

        report = {
            "test_user_id": user_id,
            "target_event": event_key,
            "query": QUESTION,
            "before_mode":
                before["personalization_mode"],
            "after_mode":
                after["personalization_mode"],
            "before": before_rows,
            "after": after_rows,
            "guest_control": control_rows,
            "preferences": preferences,
            "engagement_before":
                engagement_before,
            "engagement_after":
                engagement_after,
            "target_score_delta": score_delta,
            "rank_improvement": rank_delta,
            "preference_contribution":
                preference_contribution,
            "source_activity_count":
                len(source_actions),
            "checked_at": datetime.now(
                ZoneInfo("Asia/Seoul")
            ).isoformat()
        }

        logout(app)

    finally:

        if previous_tracking is None:

            os.environ.pop(
                "CULTURELINK_ACTIVITY_TRACKING",
                None
            )

        else:

            os.environ[
                "CULTURELINK_ACTIVITY_TRACKING"
            ] = previous_tracking

        if account:

            cleanup(account)

            assert not read_actions(
                account["user_id"]
            )

            print("[PASS] Synthetic source data cleanup")

    report_path = (
        ROOT
        / "docs/profiling/personalization_feedback_report.json"
    )

    report_path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            default=str,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== PERSONALIZATION SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("PROFILE_BASED_BASELINE: PASS")
    print("SERVICE_FEEDBACK: PASS")
    print("CDC_PROPAGATION: PASS")
    print("FEATURE_RECONCILIATION: PASS")
    print("BEHAVIOR_BASED_RANKING: PASS")
    print("SCORE_FORMULA: PASS")
    print("GUEST_ISOLATION: PASS")

    print(
        "TOTAL_DURATION_SECONDS:",
        round(
            time.monotonic() - started,
            3
        )
    )

    print("REPORT:", report_path)

    print("[SUCCESS] Personalization feedback")


if __name__ == "__main__":

    main()
