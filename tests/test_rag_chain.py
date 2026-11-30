import json
import sys

from datetime import date
from pathlib import Path

sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

from context_builder import ContextBuilder
from rag_chain import RagChain


class GuardRanker:

    def recommend(self, *args, **kwargs):

        raise AssertionError(
            "RETRIEVAL_MUST_NOT_BE_CALLED"
        )


class GuardGenerator:

    def invoke(self, *args, **kwargs):

        raise AssertionError(
            "GENERATOR_MUST_NOT_BE_CALLED"
        )


class BrokenGenerator:

    def invoke(self, *args, **kwargs):

        raise ConnectionError(
            "SIMULATED_LLM_FAILURE"
        )


class FixtureGenerator:

    def invoke(self, payload):

        context = json.loads(
            payload["context"]
        )

        return json.dumps({
            "selected": [
                {
                    "citation_id":
                        item["citation_id"],
                    "reason": "FILTER_MATCH"
                }
                for item in context
            ]
        })


class FixtureRanker:

    def recommend(self, *args, **kwargs):

        return {
            "retrieval_mode": "HYBRID",
            "personalization_mode": "BEHAVIOR_BASED",
            "candidate_count": 1,
            "results": [{
                "event_key": "TEST_EVENT",
                "title": "테스트 전시",
                "district": "영등포구",
                "category": "전시/미술",
                "venue": "테스트 문화센터",
                "start_date": date(2026, 11, 29),
                "end_date": date(2027, 12, 31),
                "price_type": "FREE",
                "min_price": 0,
                "max_price": 0,
                "is_price_searchable": True,
                "official_url":
                    "https://example.org/event",
                "as_of_date": date(2026, 11, 29),
                "semantic_score": 0.8,
                "recommendation_score": 0.7,
                "recommendation_reasons": [
                    "SEMANTIC_MATCH",
                    "USER_PREFERENCE_MATCH"
                ]
            }]
        }


class EmptyRanker:

    def recommend(self, *args, **kwargs):

        return {
            "retrieval_mode": "EMPTY",
            "personalization_mode": "EMPTY",
            "candidate_count": 0,
            "results": []
        }


def main():

    builder = ContextBuilder()

    rows = FixtureRanker().recommend()[
        "results"
    ]

    sources = builder.build_sources(rows)

    assert sources[0]["citation_id"] == "S1"
    assert sources[0]["price"] == "무료"

    print("[PASS] TC01 Context construction")

    assert builder.safe_url(
        "javascript:alert(1)"
    ) is None

    assert builder.safe_url(
        "https://example.org/event"
    ) == "https://example.org/event"

    print("[PASS] TC02 URL validation")

    assert builder.format_price({
        "price_type": "PAID",
        "is_price_searchable": True,
        "min_price": 10000,
        "max_price": 20000
    }) == "10,000원 ~ 20,000원"

    print("[PASS] TC03 Price formatting")

    chain = RagChain(
        ranker=FixtureRanker(),
        generator=FixtureGenerator()
    )

    result = chain.answer(
        "영등포구 무료 전시"
    )

    assert result["status"] == "SUCCESS"
    assert result["generation_mode"] == "LLM_STRUCTURED"
    assert result["validation_status"] == "PASS"
    assert "테스트 전시" in result["answer"]
    assert "추천 근거:" in result["answer"]

    print("[PASS] TC04 Structured generation")

    guard = RagChain(
        ranker=GuardRanker(),
        generator=GuardGenerator()
    )

    result = guard.answer(
        "영등포구 근처 무료 전시"
    )

    assert result["status"] == (
        "CLARIFICATION_REQUIRED"
    )

    print("[PASS] TC05 Unsupported condition")

    result = guard.answer(
        "마포구 또는 영등포구 전시"
    )

    assert result["error_code"] == (
        "MULTIPLE_DISTRICTS_UNSUPPORTED"
    )

    print("[PASS] TC06 Ambiguous condition")

    empty = RagChain(
        ranker=EmptyRanker(),
        generator=GuardGenerator()
    ).answer("무료 전시")

    assert empty["status"] == "EMPTY"
    assert empty["sources"] == []

    print("[PASS] TC07 Empty result")

    broken = RagChain(
        ranker=FixtureRanker(),
        generator=BrokenGenerator()
    ).answer("무료 전시")

    assert broken["status"] == "SUCCESS"

    assert broken["generation_mode"] == (
        "TEMPLATE_FALLBACK"
    )

    assert "테스트 전시" in broken["answer"]

    print("[PASS] TC08 LLM fallback")

    for question in ("나 걍 집에 있고싶은데", "저는 그냥 집에서 쉬고 싶어요."):
        result = guard.answer(question)
        assert result["status"] == "EMPTY"
        assert result["sources"] == []
        assert result["answer"] == (
            "그럼 추천할 수가 없어요. "
            "하고 싶으신 문화생활이 있다면 다시 챗 해주시길 바래요."
        )
    assert chain.answer("집에서 볼 만한 무료 전시 추천")["status"] == "SUCCESS"

    print("[PASS] TC09 Intent to stay home")
    print("REGRESSION_TESTS: 9/9 PASS")

    print("[SUCCESS] RAG regression tests")


if __name__ == "__main__":

    main()
