import json
import math
import statistics
import sys

from collections import Counter
from pathlib import Path
from datetime import date

sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

import index_gold_events as base

from rag_chain import RagChain
from query_parser import QueryParser
from trino_retriever import TrinoRetriever
from search_filters import SearchFilters

from test_rag_chain import (
    FixtureRanker,
    BrokenGenerator
)

from test_structured_rag import StaticGenerator


REPORT_PATH = Path(
    "docs/profiling/rag_e2e_report.json"
)

RESULTS = []


def normalize(value):

    if hasattr(value, "isoformat"):
        return value.isoformat()

    return value


def validate_response(result):

    assert result["status"] in {
        "SUCCESS",
        "EMPTY",
        "CLARIFICATION_REQUIRED"
    }

    assert isinstance(result["answer"], str)

    assert result["answer"].strip()

    assert math.isfinite(
        result["duration_ms"]
    )

    assert result["duration_ms"] >= 0

    if result["status"] != "SUCCESS":

        assert result["sources"] == []

        assert result["validated_reasons"] == []

        assert result["generation_mode"] == (
            "NOT_REQUIRED"
        )

        return

    sources = result["sources"]

    reasons = result["validated_reasons"]

    assert sources

    assert len(sources) == result["result_count"]

    assert len(sources) == len(reasons)

    assert len({
        source["event_key"]
        for source in sources
    }) == len(sources)

    assert [
        source["citation_id"]
        for source in sources
    ] == [
        reason["citation_id"]
        for reason in reasons
    ]

    for source, reason in zip(
        sources,
        reasons
    ):

        answer = result["answer"]

        assert source["title"] in answer

        assert source["price"] in answer

        assert source["start_date"] in answer

        assert source["end_date"] in answer

        assert (
            f'[{source["citation_id"]}]'
            in answer
        )

        assert reason["reason_text"] in answer

        if source["source_url"]:

            assert source["source_url"] in answer


def reconcile_with_gold(
    question,
    result,
    retriever
):

    parsed = QueryParser().parse(
        question,
        limit=1000
    )

    rows = retriever.search(
        parsed.filters
    )

    assert len(rows) < 1000

    expected = {
        row["event_key"]: row
        for row in rows
    }

    if result["status"] == "EMPTY":

        assert not expected

        return

    assert result["candidate_count"] == len(
        expected
    )

    for source in result["sources"]:

        key = source["event_key"]

        assert key in expected, key

        row = expected[key]

        for field in (
            "title",
            "district",
            "category",
            "venue",
            "start_date",
            "end_date",
            "price_type",
            "as_of_date",
            "gold_run_id"
        ):

            assert source[field] == normalize(
                row[field]
            ), (key, field)

        assert source["price"] == (
            RagChain()
            .context_builder
            .format_price(row)
        )


def record(
    name,
    question,
    result,
    live=False
):

    RESULTS.append({

        "test_case": name,

        "question": question,

        "status": result["status"],

        "retrieval_mode": result.get(
            "retrieval_mode"
        ),

        "personalization_mode": result.get(
            "personalization_mode"
        ),

        "generation_mode": result.get(
            "generation_mode"
        ),

        "validation_status": result.get(
            "validation_status"
        ),

        "duration_ms": result[
            "duration_ms"
        ],

        "result_count": len(
            result["sources"]
        ),

        "live": live
    })

    print(
        "[PASS]", name,
        "| STATUS:", result["status"],
        "| RESULTS:", len(result["sources"]),
        "| GENERATION:",
        result["generation_mode"],
        "| MS:", result["duration_ms"]
    )


def execute_case(
    chain,
    retriever,
    name,
    question,
    expected_status,
    user_id=None,
    expected_personalization=None,
    reconcile=True,
    live=True
):

    result = chain.answer(
        question,
        user_id=user_id,
        top_k=3
    )

    validate_response(result)

    assert result["status"] == (
        expected_status
    ), result

    if expected_personalization:

        assert result[
            "personalization_mode"
        ] == expected_personalization

    if (
        reconcile
        and result["status"] in {
            "SUCCESS",
            "EMPTY"
        }
    ):

        reconcile_with_gold(
            question,
            result,
            retriever
        )

    record(
        name,
        question,
        result,
        live=live
    )

    return result


def main():

    chain = RagChain()

    retriever = TrinoRetriever()

    before = base.scroll_points(
        with_vectors=True
    )

    print(
        "PRODUCTION_POINTS_BEFORE:",
        len(before)
    )

    # TC01: 복합 조건

    result = execute_case(
        chain,
        retriever,
        "TC01 Combined filters",
        "영등포구 무료 전시 추천해줘",
        "SUCCESS"
    )

    assert all(
        source["district"] == "영등포구"
        and source["price_type"] == "FREE"
        and source["category"] == "전시/미술"
        for source in result["sources"]
    )

    # TC02: 예산 제한

    execute_case(
        chain,
        retriever,
        "TC02 Budget filter",
        "2만원 이하 문화행사 추천해줘",
        "SUCCESS"
    )

    # TC03: 상대 날짜

    question = "다음 주말 무료 전시 추천해줘"

    parsed = QueryParser().parse(
        question
    )

    matching = retriever.search(
        parsed.filters
    )

    result = execute_case(
        chain,
        retriever,
        "TC03 Relative date",
        question,
        "SUCCESS" if matching else "EMPTY"
    )

    for source in result["sources"]:

        start = date.fromisoformat(
            source["start_date"]
        )

        end = date.fromisoformat(
            source["end_date"]
        )

        assert start <= (
            parsed.filters.end_date
        )

        assert end >= (
            parsed.filters.start_date
        )

    # TC04: 의미 검색

    execute_case(
        chain,
        retriever,
        "TC04 Semantic search",
        "미래 기술과 예술이 결합된 행사",
        "SUCCESS"
    )

    # TC05: 개인화

    execute_case(
        chain,
        retriever,
        "TC05 Personalization",
        "서울 무료 전시 추천해줘",
        "SUCCESS",
        user_id=4,
        expected_personalization=(
            "BEHAVIOR_BASED"
        )
    )

    # TC06: 비로그인 사용자

    execute_case(
        chain,
        retriever,
        "TC06 Cold start",
        "서울 무료 전시 추천해줘",
        "SUCCESS",
        expected_personalization=(
            "COLD_START"
        )
    )

    # TC07: 잘못된 예산

    execute_case(
        chain,
        retriever,
        "TC07 Invalid budget",
        "0원 미만 전시",
        "CLARIFICATION_REQUIRED"
    )

    # TC08: 미지원 시간 조건

    execute_case(
        chain,
        retriever,
        "TC08 Unsupported time",
        "내일 오후 무료 전시",
        "CLARIFICATION_REQUIRED"
    )

    # TC09: 복수 지역

    execute_case(
        chain,
        retriever,
        "TC09 Multiple districts",
        "마포구 또는 영등포구 전시",
        "CLARIFICATION_REQUIRED"
    )

    # TC10: 결과 없음
    # 실제 데이터에 결과가 없는지 사전 확인한다.

    question = (
        "2090-01-01 유료 연극 추천해줘"
    )

    parsed = QueryParser().parse(
        question,
        limit=1000
    )

    assert not retriever.search(
        parsed.filters
    ), "EMPTY_TEST_FIXTURE_CHANGED"

    execute_case(
        chain,
        retriever,
        "TC10 Empty result",
        question,
        "EMPTY"
    )

    # TC11: 잘못된 출처 생성

    invalid_chain = RagChain(
        ranker=FixtureRanker(),
        generator=StaticGenerator(
            json.dumps({
                "selected": [{
                    "citation_id": "S5",
                    "reason": "FILTER_MATCH"
                }]
            })
        )
    )

    result = execute_case(
        invalid_chain,
        retriever,
        "TC11 Invalid citation",
        "영등포구 무료 전시",
        "SUCCESS",
        reconcile=False,
        live=False
    )

    assert result["generation_mode"] == (
        "VALIDATION_FALLBACK"
    )

    assert result["validation_error"] == (
        "UNKNOWN_CITATION_ID"
    )

    # TC12: 생성 모델 장애

    broken_chain = RagChain(
        ranker=FixtureRanker(),
        generator=BrokenGenerator()
    )

    result = execute_case(
        broken_chain,
        retriever,
        "TC12 LLM failure",
        "무료 전시",
        "SUCCESS",
        reconcile=False,
        live=False
    )

    assert result["generation_mode"] == (
        "TEMPLATE_FALLBACK"
    )

    # 실제 Collection 변경 여부

    after = base.scroll_points(
        with_vectors=True
    )

    assert before == after

    print(
        "[PASS] Production collection unchanged"
    )

    assert len(RESULTS) == 12

    live_success = [
        result for result in RESULTS
        if result["live"]
        and result["status"] == "SUCCESS"
    ]

    durations = sorted(
        result["duration_ms"]
        for result in live_success
    )

    generation_modes = Counter(
        result["generation_mode"]
        for result in live_success
    )

    summary = {

        "test_cases": len(RESULTS),

        "passed": len(RESULTS),

        "failed": 0,

        "live_success_cases": len(
            live_success
        ),

        "generation_modes": dict(
            generation_modes
        ),

        "mean_latency_ms": round(
            statistics.mean(durations),
            2
        ),

        "median_latency_ms": round(
            statistics.median(durations),
            2
        ),

        "min_latency_ms": min(durations),

        "max_latency_ms": max(durations),

        "production_points": len(after),

        "production_modified": 0
    }

    REPORT_PATH.write_text(
        json.dumps(
            {
                "summary": summary,
                "test_results": RESULTS
            },
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== RAG E2E SUMMARY =====")

    for key, value in summary.items():

        print(
            key.upper() + ":",
            value
        )

    print("REPORT:", REPORT_PATH)

    print("SOURCE_GROUNDING: PASS")

    print("FALLBACK_VALIDATION: PASS")

    print(
        "[SUCCESS] RAG end-to-end validation"
    )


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
