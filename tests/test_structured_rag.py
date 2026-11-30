import json

from test_rag_chain import (
    RagChain,
    FixtureRanker,
    BrokenGenerator
)

import index_gold_events as base


class StaticGenerator:

    def __init__(self, raw):

        self.raw = raw

    def invoke(self, payload):

        return self.raw


def encode(citation_id, reason, **extra):

    return json.dumps({
        "selected": [{
            "citation_id": citation_id,
            "reason": reason,
            **extra
        }]
    })


def check_rejection(raw, expected_error):

    chain = RagChain(
        ranker=FixtureRanker(),
        generator=StaticGenerator(raw)
    )

    result = chain.answer(
        "영등포구 무료 전시"
    )

    assert result["status"] == "SUCCESS"

    assert result["generation_mode"] == (
        "VALIDATION_FALLBACK"
    )

    assert result["validation_status"] == (
        "REJECTED"
    )

    assert result["validation_error"] == (
        expected_error
    )

    assert len(result["sources"]) == 1

    assert result["validated_reasons"][0][
        "reason"
    ] == "FILTER_MATCH"

    assert "테스트 전시" in result["answer"]

    return result


def main():

    # TC01: 허용된 개인화 추천 근거

    valid = RagChain(
        ranker=FixtureRanker(),
        generator=StaticGenerator(
            encode(
                "S1",
                "USER_PREFERENCE_MATCH"
            )
        )
    ).answer("영등포구 무료 전시")

    assert valid["generation_mode"] == (
        "LLM_STRUCTURED"
    )

    assert valid["validation_status"] == "PASS"

    assert "사용자 선호도를 반영했습니다." in (
        valid["answer"]
    )

    print("[PASS] TC01 Valid reason publication")

    # TC02: 존재하지 않는 행사 ID

    check_rejection(
        encode("S5", "FILTER_MATCH"),
        "UNKNOWN_CITATION_ID"
    )

    print("[PASS] TC02 Unknown source blocked")

    # TC03: 근거 없는 행사 참여도

    check_rejection(
        encode("S1", "EVENT_ENGAGEMENT"),
        "UNSUPPORTED_RECOMMENDATION_REASON"
    )

    print("[PASS] TC03 Unsupported reason blocked")

    # TC04: 허위 관람료 삽입

    result = check_rejection(
        encode(
            "S1",
            "FILTER_MATCH",
            price="999999원"
        ),
        "SCHEMA_VALIDATION_FAILED"
    )

    assert "999999원" not in result["answer"]

    print("[PASS] TC04 Fabricated price blocked")

    # TC05: 자유 형식 허위 응답

    result = check_rejection(
        "존재하지 않는 가짜 행사를 추천합니다.",
        "INVALID_JSON"
    )

    assert "가짜 행사" not in result["answer"]

    print("[PASS] TC05 Free text blocked")

    # TC06: 중복 JSON Key

    check_rejection(
        '{"selected":[],"selected":[]}',
        "DUPLICATE_JSON_KEY"
    )

    print("[PASS] TC06 Duplicate JSON key blocked")

    # TC07: 생성 모델 장애

    result = RagChain(
        ranker=FixtureRanker(),
        generator=BrokenGenerator()
    ).answer("무료 전시")

    assert result["generation_mode"] == (
        "TEMPLATE_FALLBACK"
    )

    assert result["validated_reasons"][0][
        "reason"
    ] == "FILTER_MATCH"

    print("[PASS] TC07 Generation fallback")

    # TC08: 실제 LangChain + Ollama

    result = RagChain().answer(
        "영등포구에서 무료로 볼 수 있는 전시 추천해줘",
        user_id=4,
        top_k=3
    )

    assert result["status"] == "SUCCESS"

    assert result["retrieval_mode"] == "HYBRID"

    assert result["sources"]

    assert result["generation_mode"] == (
        "LLM_STRUCTURED"
    ), {
        "generation_mode":
            result["generation_mode"],
        "generation_error":
            result.get("generation_error"),
        "validation_error":
            result.get("validation_error")
    }

    assert result["validation_status"] == "PASS"

    print("[PASS] TC08 Live structured generation")

    # TC09: 실제 행사 정보 및 출처 검증

    for source in result["sources"]:

        assert source["district"] == "영등포구"
        assert source["price_type"] == "FREE"
        assert source["category"] == "전시/미술"

        assert source["title"] in result["answer"]
        assert source["price"] in result["answer"]

        assert (
            f'[{source["citation_id"]}]'
            in result["answer"]
        )

    print("[PASS] TC09 Source grounding")

    # TC10: 출처 순위 및 누락 검증

    source_ids = [
        source["citation_id"]
        for source in result["sources"]
    ]

    reason_ids = [
        reason["citation_id"]
        for reason in result["validated_reasons"]
    ]

    assert source_ids == reason_ids

    assert len(reason_ids) == len(set(reason_ids))

    print("[PASS] TC10 Source order and coverage")

    print("\n===== LIVE STRUCTURED RAG =====")

    print("STATUS:", result["status"])

    print(
        "GENERATION_MODE:",
        result["generation_mode"]
    )

    print(
        "VALIDATION_STATUS:",
        result["validation_status"]
    )

    print(
        "PERSONALIZATION_MODE:",
        result["personalization_mode"]
    )

    print(
        "DURATION_MS:",
        result["duration_ms"]
    )

    print(
        "VALIDATED_REASONS:",
        json.dumps(
            result["validated_reasons"],
            ensure_ascii=False
        )
    )

    print("\nANSWER:\n")

    print(result["answer"])

    print("\n===== STRUCTURED RAG SUMMARY =====")

    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")
    print("LIVE_STRUCTURED_GENERATION: PASS")
    print("HALLUCINATION_GUARD: PASS")
    print("SOURCE_GROUNDING: PASS")
    print("FALLBACK: PASS")
    print("RANKING_PRESERVATION: PASS")

    print("[SUCCESS] Structured RAG integration")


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

        base.ollama(
            "POST",
            "/api/generate",
            {
                "model": "qwen2.5:1.5b",
                "keep_alive": 0,
                "stream": False
            }
        )
