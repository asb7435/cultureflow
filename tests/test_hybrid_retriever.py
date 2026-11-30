import copy
import sys
import requests

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

import index_gold_events as base

from search_filters import SearchFilters
from trino_retriever import TrinoRetriever
from qdrant_retriever import QdrantRetriever

from hybrid_retriever import (
    HybridRetriever,
    IndexConsistencyError
)


def keys(rows):

    return {
        row["event_key"]
        for row in rows
    }


class UnavailableQdrant:

    def candidates(self, *args, **kwargs):

        raise requests.ConnectionError(
            "SIMULATED_QDRANT_FAILURE"
        )


class EmptyGuardQdrant:

    def candidates(self, *args, **kwargs):

        raise AssertionError(
            "QDRANT_MUST_NOT_BE_CALLED"
        )


class MissingPointQdrant:

    def __init__(self, original):

        self.original = original

    def candidates(self, *args, **kwargs):

        result = dict(
            self.original.candidates(
                *args,
                **kwargs
            )
        )

        if result:

            result.pop(
                next(iter(result))
            )

        return result


class StalePayloadQdrant:

    def __init__(self, original):

        self.original = original

    def candidates(self, *args, **kwargs):

        result = copy.deepcopy(
            self.original.candidates(
                *args,
                **kwargs
            )
        )

        if result:

            first = next(iter(result))

            result[first]["title"] = (
                "STALE_TITLE"
            )

        return result


class UnavailableEmbedding:

    def __init__(self, original):

        self.original = original

    def candidates(self, *args, **kwargs):

        return self.original.candidates(
            *args,
            **kwargs
        )

    def search(self, *args, **kwargs):

        raise requests.ConnectionError(
            "SIMULATED_OLLAMA_FAILURE"
        )


class UnavailableTrino:

    def search(self, *args, **kwargs):

        raise requests.ConnectionError(
            "SIMULATED_TRINO_FAILURE"
        )


def assert_fallback(result):

    assert result["retrieval_mode"] == (
        "STRUCTURED_FALLBACK"
    )

    assert result["fallback_reason"]

    assert all(
        row["semantic_score"] is None
        and row["semantic_rank"] is None
        for row in result["results"]
    )


def main():

    trino = TrinoRetriever()

    qdrant = QdrantRetriever()

    hybrid = HybridRetriever(
        trino,
        qdrant
    )

    before = base.scroll_points(
        with_vectors=True
    )

    query = "서울 무료 미술 전시"

    filters = SearchFilters(
        category="전시/미술",
        price_type="FREE"
    )

    source = trino.search(
        SearchFilters(
            category="전시/미술",
            price_type="FREE",
            limit=1000
        )
    )

    assert source

    # TC01: Standard hybrid retrieval

    result = hybrid.search(
        query,
        filters,
        top_k=5
    )

    assert result["retrieval_mode"] == "HYBRID"

    assert result["candidate_count"] == len(
        source
    )

    assert result["result_count"] == min(
        5, len(source)
    )

    assert keys(result["results"]) <= keys(source)

    print(
        "[PASS] TC01 Hybrid retrieval",
        "| CANDIDATES:",
        result["candidate_count"],
        "| RESULTS:",
        result["result_count"],
        "| MS:",
        result["duration_ms"]
    )

    # TC02: Semantic rank

    scores = [
        row["semantic_score"]
        for row in result["results"]
    ]

    assert scores == sorted(
        scores,
        reverse=True
    )

    print("[PASS] TC02 Semantic ranking")

    # TC03: Authoritative source data

    source_map = {
        row["event_key"]: row
        for row in source
    }

    for row in result["results"]:

        expected = source_map[
            row["event_key"]
        ]

        for field, value in expected.items():

            assert row[field] == value

    print("[PASS] TC03 Gold source authority")

    # TC04: Combined conditions

    today = datetime.now(
        ZoneInfo("Asia/Seoul")
    ).date()

    start = today + timedelta(days=7)
    end = start + timedelta(days=1)

    combined = hybrid.search(
        "AI 기술 미디어아트 전시",
        SearchFilters(
            district="영등포구",
            category="전시/미술",
            price_type="FREE",
            max_budget=0,
            start_date=start,
            end_date=end
        ),
        top_k=5
    )

    assert combined["retrieval_mode"] == "HYBRID"

    for row in combined["results"]:

        assert row["district"] == "영등포구"
        assert row["category"] == "전시/미술"
        assert row["price_type"] == "FREE"
        assert row["is_price_searchable"] is True
        assert row["start_date"] <= end
        assert row["end_date"] >= start

    print(
        "[PASS] TC04 Combined filters",
        "| RESULTS:", combined["result_count"]
    )

    # TC05: Empty source avoids vector search

    empty_hybrid = HybridRetriever(
        trino,
        EmptyGuardQdrant()
    )

    empty = empty_hybrid.search(
        query,
        SearchFilters(
            district="존재하지않는지역"
        )
    )

    assert empty["retrieval_mode"] == "EMPTY"
    assert empty["results"] == []

    print("[PASS] TC05 Empty source short circuit")

    # TC06: Qdrant failure

    unavailable = HybridRetriever(
        trino,
        UnavailableQdrant()
    )

    fallback = unavailable.search(
        query,
        filters
    )

    assert_fallback(fallback)

    assert keys(
        fallback["results"]
    ) <= keys(source)

    print("[PASS] TC06 Qdrant fallback")

    # TC07: Missing point

    missing = HybridRetriever(
        trino,
        MissingPointQdrant(qdrant)
    )

    result_missing = missing.search(
        query,
        filters
    )

    assert_fallback(result_missing)

    print("[PASS] TC07 Missing point fallback")

    # TC08: Stale metadata

    stale = HybridRetriever(
        trino,
        StalePayloadQdrant(qdrant)
    )

    result_stale = stale.search(
        query,
        filters
    )

    assert_fallback(result_stale)

    print("[PASS] TC08 Stale payload fallback")

    # TC09: Ollama failure

    embedding_failure = HybridRetriever(
        trino,
        UnavailableEmbedding(qdrant)
    )

    result_embedding = embedding_failure.search(
        query,
        filters
    )

    assert_fallback(result_embedding)

    print("[PASS] TC09 Embedding fallback")

    # TC10: Strict mode

    try:

        missing.search(
            query,
            filters,
            allow_fallback=False
        )

    except IndexConsistencyError:

        pass

    else:

        raise AssertionError(
            "STRICT_MODE_FAILED"
        )

    print("[PASS] TC10 Strict mode")

    # TC11: Trino failure

    trino_failure = HybridRetriever(
        UnavailableTrino(),
        EmptyGuardQdrant()
    )

    try:

        trino_failure.search(
            query,
            filters
        )

    except requests.ConnectionError:

        pass

    else:

        raise AssertionError(
            "TRINO_FAILURE_NOT_PROPAGATED"
        )

    print("[PASS] TC11 Trino failure propagation")

    # TC12: Top-K and candidate separation

    limited = hybrid.search(
        query,
        SearchFilters(
            price_type="FREE",
            category="전시/미술",
            limit=2
        ),
        top_k=5
    )

    assert limited["retrieval_mode"] == "HYBRID"

    assert limited["candidate_count"] == len(
        source
    )

    assert limited["result_count"] == min(
        2, len(source)
    )

    print("[PASS] TC12 Candidate limit separation")

    # TC13: Production collection unchanged

    after = base.scroll_points(
        with_vectors=True
    )

    assert before == after

    print("[PASS] TC13 Collection unchanged")

    print("\n===== HYBRID SEARCH SAMPLE =====")

    for row in combined["results"]:

        print(
            "RANK:", row["retrieval_rank"],
            "| SCORE:",
            round(row["semantic_score"], 6),
            "| EVENT:", row["event_key"],
            "| TITLE:", row["title"]
        )

    print("\n===== HYBRID RETRIEVER SUMMARY =====")

    print("TEST_CASES: 13")
    print("PASSED: 13")
    print("FAILED: 0")
    print("STRUCTURED_FILTERING: PASS")
    print("SEMANTIC_RANKING: PASS")
    print("SOURCE_AUTHORITY: PASS")
    print("INDEX_CONSISTENCY: PASS")
    print("FALLBACK_TESTS: PASS")
    print("PRODUCTION_MODIFIED: 0")

    print("[SUCCESS] Hybrid retrieval")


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
