import math
import sys

from pathlib import Path

sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

import index_gold_events as base

from search_filters import SearchFilters
from feature_repository import FeatureRepository
from personalized_ranker import (
    PersonalizedRanker,
    RankingWeights
)


def behavior(view=0, click=0, favorite=0):

    return {
        "view_count": view,
        "click_count": click,
        "current_favorite_count": favorite
    }


def fixture_rows():

    return [
        {
            "event_key": "TEST_A",
            "district": "마포구",
            "category": "전시/미술",
            "semantic_score": 0.80
        },
        {
            "event_key": "TEST_B",
            "district": "영등포구",
            "category": "전시/미술",
            "semantic_score": 0.76
        }
    ]


class BrokenRepository:

    def get_user(self, user_id):

        raise ConnectionError(
            "SIMULATED_FEATURE_FAILURE"
        )


class FixtureHybrid:

    def search(self, *args, **kwargs):

        rows = fixture_rows()

        return {
            "retrieval_mode": "HYBRID",
            "fallback_reason": None,
            "candidate_count": len(rows),
            "result_count": len(rows),
            "duration_ms": 0.0,
            "results": rows
        }


class FallbackHybrid:

    def search(self, *args, **kwargs):

        rows = fixture_rows()

        for row in rows:
            row["semantic_score"] = None

        return {
            "retrieval_mode": "STRUCTURED_FALLBACK",
            "fallback_reason": "TEST_FAILURE",
            "candidate_count": len(rows),
            "result_count": len(rows),
            "duration_ms": 0.0,
            "results": rows
        }


def main():

    repository = FeatureRepository()

    ranker = PersonalizedRanker(
        repository=repository
    )

    # TC01: 실제 사용자 Feature 조회

    users = repository.execute(
        """
        SELECT
            user_id,
            preferred_district
        FROM cultureflow.silver.app_users
        WHERE is_deleted = FALSE
          AND is_active = TRUE
        ORDER BY user_id
        """
    )

    assert users

    user_id = int(users[-1]["user_id"])

    user = repository.get_user(user_id)

    assert user is not None

    preferences = repository.get_preferences(
        user_id
    )

    assert preferences

    print(
        "[PASS] TC01 User features",
        "| USER_ID:", user_id,
        "| PREFERENCES:", len(preferences)
    )

    # TC02: 실제 행사 참여도

    engagement = repository.get_engagement([
        "SEOUL_144670",
        "SEOUL_149167"
    ])

    assert len(engagement) == 2

    assert all(
        row["view_count"] >= 0
        and row["click_count"] >= 0
        for row in engagement.values()
    )

    print("[PASS] TC02 Event engagement")

    # TC03: 행동별 가중치

    score = ranker.behavior_weight(
        behavior(1, 2, 3)
    )

    assert score == 14

    print("[PASS] TC03 Behavior weighting")

    # TC04: Dimension별 선호도 정규화

    synthetic_preferences = {
        ("DISTRICT", "영등포구"):
            behavior(click=3),
        ("DISTRICT", "마포구"):
            behavior(view=2),
        ("CATEGORY", "전시/미술"):
            behavior(favorite=1)
    }

    normalized = (
        ranker.normalize_preferences(
            synthetic_preferences
        )
    )

    assert math.isclose(
        normalized[("DISTRICT", "영등포구")],
        0.75
    )

    assert math.isclose(
        normalized[("DISTRICT", "마포구")],
        0.25
    )

    assert normalized[
        ("CATEGORY", "전시/미술")
    ] == 1.0

    print("[PASS] TC04 Preference normalization")

    # TC05: Cold start

    rows = fixture_rows()

    anonymous = ranker.rank(
        rows,
        None,
        {},
        {}
    )

    assert anonymous[0]["event_key"] == (
        "TEST_A"
    )

    print("[PASS] TC05 Cold start")

    # TC06: 개인화로 실제 순위 변경

    personalized = ranker.rank(
        rows,
        {
            "preferred_district": "영등포구"
        },
        {
            ("DISTRICT", "영등포구"):
                behavior(click=5),
            ("CATEGORY", "전시/미술"):
                behavior(view=1)
        },
        {}
    )

    assert personalized[0]["event_key"] == (
        "TEST_B"
    )

    print("[PASS] TC06 Personalized reranking")

    # TC07: 등록 선호 지역

    profile = ranker.rank(
        rows,
        {
            "preferred_district": "영등포구"
        },
        {},
        {}
    )

    assert profile[0]["event_key"] == (
        "TEST_B"
    )

    print("[PASS] TC07 Profile-based ranking")

    # TC08: 행사 참여도

    popular = ranker.rank(
        rows,
        None,
        {},
        {
            "TEST_B": behavior(
                view=3,
                click=2,
                favorite=1
            )
        }
    )

    assert popular[0]["event_key"] == (
        "TEST_B"
    )

    print("[PASS] TC08 Engagement ranking")

    # TC09: 가중치 및 점수 범위

    for result in (
        anonymous,
        personalized,
        profile,
        popular
    ):

        for row in result:

            assert (
                0 <= row["recommendation_score"]
                <= 1.00000001
            )

    try:

        RankingWeights(
            semantic=0.8,
            preference=0.5,
            engagement=0.1
        )

    except ValueError:

        pass

    else:

        raise AssertionError(
            "INVALID_WEIGHTS_ACCEPTED"
        )

    print("[PASS] TC09 Score validation")

    # TC10: Feature 장애 대응

    broken = PersonalizedRanker(
        hybrid=FixtureHybrid(),
        repository=BrokenRepository()
    )

    result = broken.recommend(
        "테스트 전시",
        user_id=1,
        top_k=2
    )

    assert result[
        "personalization_mode"
    ] == "FEATURE_FALLBACK"

    assert result["result_count"] == 2

    assert result["results"][0][
        "event_key"
    ] == "TEST_A"

    print("[PASS] TC10 Feature fallback")

    # TC11: 의미 검색 장애 대응

    fallback = PersonalizedRanker(
        hybrid=FallbackHybrid(),
        repository=BrokenRepository()
    )

    result = fallback.recommend(
        "테스트 전시",
        top_k=2
    )

    assert result[
        "personalization_mode"
    ] == "STRUCTURED_FALLBACK"

    assert all(
        row["recommendation_score"] is None
        for row in result["results"]
    )

    assert result["results"][0][
        "event_key"
    ] == "TEST_A"

    print("[PASS] TC11 Structured fallback")

    # TC12: 실제 End-to-End 개인화 검색

    result = ranker.recommend(
        "서울에서 무료로 볼 수 있는 미술 전시",
        filters=SearchFilters(
            price_type="FREE",
            category="전시/미술"
        ),
        user_id=user_id,
        top_k=5
    )

    assert result[
        "retrieval_mode"
    ] == "HYBRID"

    assert result[
        "personalization_mode"
    ] == "BEHAVIOR_BASED"

    assert result["result_count"] == 5

    assert result[
        "rerank_candidate_count"
    ] > 5

    scores = [
        row["recommendation_score"]
        for row in result["results"]
    ]

    assert scores == sorted(
        scores,
        reverse=True
    )

    assert all(
        row["price_type"] == "FREE"
        and row["category"] == "전시/미술"
        for row in result["results"]
    )

    print("[PASS] TC12 Live personalized retrieval")

    print("\n===== PERSONALIZED RECOMMENDATIONS =====")

    print(
        "USER_ID:", user_id,
        "| MODE:",
        result["personalization_mode"]
    )

    print(
        "STRUCTURED_CANDIDATES:",
        result["candidate_count"]
    )

    print(
        "RERANK_CANDIDATES:",
        result["rerank_candidate_count"]
    )

    for row in result["results"]:

        print(
            "RANK:",
            row["recommendation_rank"],
            "| SCORE:",
            round(
                row["recommendation_score"],
                4
            ),
            "| SEMANTIC:",
            round(
                row["normalized_semantic_score"],
                4
            ),
            "| PREFERENCE:",
            round(row["preference_score"], 4),
            "| ENGAGEMENT:",
            round(row["engagement_score"], 4),
            "| EVENT:",
            row["event_key"],
            "| TITLE:",
            row["title"]
        )

    print("\n===== PERSONALIZED RANKING SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("BEHAVIOR_FEATURES: PASS")
    print("PERSONALIZED_RERANKING: PASS")
    print("COLD_START: PASS")
    print("FEATURE_FALLBACK: PASS")
    print("LIVE_RETRIEVAL: PASS")

    print("[SUCCESS] Personalized ranking")


if __name__ == "__main__":

    try:

        main()

    finally:

        base.ollama(
            "POST",
            "/api/embed",
            {
                "model": base.EMBEDDING_MODEL,
                "keep_alive": 0
            }
        )
