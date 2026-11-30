import math
import sys
import time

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


def keys(rows):

    return {
        row["event_key"]
        for row in rows
    }


def compare_candidates(
    qdrant,
    trino,
    label,
    filters
):

    expected = trino.search(filters)

    candidates = qdrant.candidates(
        filters
    )

    actual = list(
        candidates.values()
    )

    assert keys(expected) == keys(actual), {
        "missing": keys(expected) - keys(actual),
        "extra": keys(actual) - keys(expected)
    }

    expected_by_key = {
        row["event_key"]: row
        for row in expected
    }

    for payload in actual:

        source = expected_by_key[
            payload["event_key"]
        ]

        for field, value in source.items():

            if hasattr(value, "isoformat"):

                value = value.isoformat()

            assert payload[field] == value, (
                payload["event_key"],
                field,
                payload[field],
                value
            )

    print(
        f"[PASS] {label}",
        "| EXPECTED:", len(expected),
        "| ACTUAL:", len(actual),
        "| MISMATCH: 0"
    )

    return candidates


def cosine(a, b):

    dot = sum(
        x * y for x, y in zip(a, b)
    )

    norm_a = math.sqrt(
        sum(x * x for x in a)
    )

    norm_b = math.sqrt(
        sum(x * x for x in b)
    )

    return dot / (norm_a * norm_b)


def main():

    qdrant = QdrantRetriever()

    trino = TrinoRetriever()

    before = base.scroll_points(
        with_vectors=True
    )

    today = datetime.now(
        ZoneInfo("Asia/Seoul")
    ).date()

    start = today + timedelta(days=7)

    end = start + timedelta(days=1)

    # ======================================
    # TC01-TC08: Candidate Reconciliation
    # ======================================

    cases = [
        (
            "TC01 All events",
            SearchFilters(limit=1000)
        ),
        (
            "TC02 Free events",
            SearchFilters(
                price_type="FREE",
                limit=1000
            )
        ),
        (
            "TC03 Paid events",
            SearchFilters(
                price_type="PAID",
                limit=1000
            )
        ),
        (
            "TC04 Free exhibition",
            SearchFilters(
                price_type="FREE",
                category="전시/미술",
                limit=1000
            )
        ),
        (
            "TC05 District",
            SearchFilters(
                district="영등포구",
                limit=1000
            )
        ),
        (
            "TC06 Budget",
            SearchFilters(
                max_budget=20000,
                limit=1000
            )
        ),
        (
            "TC07 Date overlap",
            SearchFilters(
                start_date=start,
                end_date=end,
                limit=1000
            )
        ),
        (
            "TC08 Combined filters",
            SearchFilters(
                district="영등포구",
                category="전시/미술",
                price_type="FREE",
                start_date=start,
                end_date=end,
                limit=1000
            )
        )
    ]

    for label, filters in cases:

        compare_candidates(
            qdrant,
            trino,
            label,
            filters
        )

    # ======================================
    # TC09: Empty result
    # ======================================

    assert qdrant.search(
        "미술 전시",
        SearchFilters(
            district="존재하지않는지역"
        )
    ) == []

    print("[PASS] TC09 Empty result")

    # ======================================
    # TC10: Semantic Search
    # ======================================

    query = "서울에서 무료로 볼 수 있는 미술 전시"

    filters = SearchFilters(
        price_type="FREE",
        category="전시/미술"
    )

    started = time.monotonic()

    results = qdrant.search(
        query,
        filters,
        top_k=5
    )

    duration = time.monotonic() - started

    assert len(results) == 5

    assert len(keys(results)) == 5

    assert all(
        row["price_type"] == "FREE"
        and row["category"] == "전시/미술"
        for row in results
    )

    print(
        "[PASS] TC10 Semantic search",
        "| SECONDS:", round(duration, 3)
    )

    # ======================================
    # TC11: Exact Cosine Reconciliation
    # ======================================

    query_vector = base.embed_texts(
        [query]
    )[0]

    candidates = qdrant.candidates(
        filters
    )

    expected_scores = {
        key: cosine(
            query_vector,
            before[key]["vector"]
        )
        for key in candidates
    }

    ranked_scores = sorted(
        expected_scores.values(),
        reverse=True
    )[:5]

    exact_results = qdrant.search(
        query,
        filters,
        top_k=5,
        query_vector=query_vector
    )

    for rank, row in enumerate(exact_results):

        expected = expected_scores[
            row["point_id"]
        ]

        actual = row["semantic_score"]

        assert abs(expected - actual) < 1e-5

        assert abs(
            ranked_scores[rank] - actual
        ) < 1e-5

    print(
        "[PASS] TC11 Exact cosine reconciliation"
    )

    # ======================================
    # TC12: Restricted candidate IDs
    # ======================================

    allowed = [
        row["event_key"]
        for row in results[:2]
    ]

    restricted = qdrant.search(
        query,
        filters,
        top_k=5,
        allowed_event_keys=allowed
    )

    assert keys(restricted) == set(allowed)

    assert len(restricted) == 2

    assert qdrant.search(
        query,
        filters,
        allowed_event_keys=[]
    ) == []

    print("[PASS] TC12 Candidate restriction")

    # ======================================
    # TC13: Invalid input
    # ======================================

    invalid = [
        ("", 5),
        (" ", 5),
        ("전시", 0),
        ("전시", 101),
        ("전시", True),
        ("가" * 2001, 5)
    ]

    for text, k in invalid:

        try:

            qdrant.search(
                text,
                top_k=k
            )

        except ValueError:

            pass

        else:

            raise AssertionError(
                "INVALID_INPUT_ACCEPTED"
            )

    print("[PASS] TC13 Invalid input")

    # ======================================
    # TC14: Read-only verification
    # ======================================

    after = base.scroll_points(
        with_vectors=True
    )

    assert before == after

    print("[PASS] TC14 Collection unchanged")

    print("\n===== SEMANTIC SEARCH SAMPLE =====")

    for row in results:

        print(
            "RANK:", row["semantic_rank"],
            "| SCORE:",
            round(row["semantic_score"], 6),
            "| EVENT:", row["event_key"],
            "| TITLE:", row["title"]
        )

    print("\n===== QDRANT RETRIEVER SUMMARY =====")

    print("TEST_CASES: 14")
    print("PASSED: 14")
    print("FAILED: 0")
    print("TRINO_CANDIDATE_MATCH: PASS")
    print("PAYLOAD_RECONCILIATION: PASS")
    print("EXACT_COSINE_RECONCILIATION: PASS")
    print("CANDIDATE_RESTRICTION: PASS")
    print("PRODUCTION_MODIFIED: 0")

    print("[SUCCESS] Qdrant semantic retriever")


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
