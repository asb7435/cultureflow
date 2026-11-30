import sys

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

from search_filters import SearchFilters
from trino_retriever import TrinoRetriever


def event_keys(rows):

    return {
        row["event_key"]
        for row in rows
    }


def compare(
    retriever,
    source,
    name,
    filters,
    predicate
):

    expected = [
        row for row in source
        if predicate(row)
    ]

    actual = retriever.search(filters)

    missing = (
        event_keys(expected)
        - event_keys(actual)
    )

    extra = (
        event_keys(actual)
        - event_keys(expected)
    )

    assert not missing, missing

    assert not extra, extra

    expected_rows = {
        row["event_key"]: row
        for row in expected
    }

    for row in actual:

        assert row == expected_rows[
            row["event_key"]
        ]

    print(
        f"[PASS] {name}",
        "| EXPECTED:", len(expected),
        "| ACTUAL:", len(actual),
        "| MISMATCH: 0"
    )

    return actual


def main():

    retriever = TrinoRetriever()

    today = datetime.now(
        ZoneInfo("Asia/Seoul")
    ).date()

    source = retriever.search(
        SearchFilters(limit=1000)
    )

    assert source, "EMPTY_SOURCE"

    assert len(source) < 1000, (
        "SOURCE_TEST_LIMIT_EXCEEDED"
    )

    assert all(
        row["end_date"] >= today
        for row in source
    )

    print("SOURCE_ROWS:", len(source))

    print("SEARCH_DATE:", today)

    print("[PASS] TC01 Source connection")

    compare(
        retriever,
        source,
        "TC02 FREE",
        SearchFilters(
            price_type="FREE",
            limit=1000
        ),
        lambda row:
            row["price_type"] == "FREE"
    )

    compare(
        retriever,
        source,
        "TC03 PAID",
        SearchFilters(
            price_type="PAID",
            limit=1000
        ),
        lambda row:
            row["price_type"] == "PAID"
    )

    compare(
        retriever,
        source,
        "TC04 FREE EXHIBITION",
        SearchFilters(
            category="전시/미술",
            price_type="FREE",
            limit=1000
        ),
        lambda row:
            row["category"] == "전시/미술"
            and row["price_type"] == "FREE"
    )

    compare(
        retriever,
        source,
        "TC05 DISTRICT",
        SearchFilters(
            district="영등포구",
            limit=1000
        ),
        lambda row:
            row["district"] == "영등포구"
    )

    budget = 20000

    compare(
        retriever,
        source,
        "TC06 BUDGET",
        SearchFilters(
            max_budget=budget,
            limit=1000
        ),
        lambda row:
            row["is_price_searchable"] is True
            and (
                row["price_type"] == "FREE"
                or (
                    row["price_type"] == "PAID"
                    and row["max_price"] is not None
                    and row["max_price"] <= budget
                )
            )
    )

    start = today + timedelta(days=7)

    end = start + timedelta(days=1)

    compare(
        retriever,
        source,
        "TC07 DATE OVERLAP",
        SearchFilters(
            start_date=start,
            end_date=end,
            limit=1000
        ),
        lambda row:
            row["start_date"] <= end
            and row["end_date"] >= start
    )

    compare(
        retriever,
        source,
        "TC08 COMBINED FILTERS",
        SearchFilters(
            district="영등포구",
            category="전시/미술",
            price_type="FREE",
            start_date=start,
            end_date=end,
            limit=1000
        ),
        lambda row:
            row["district"] == "영등포구"
            and row["category"] == "전시/미술"
            and row["price_type"] == "FREE"
            and row["start_date"] <= end
            and row["end_date"] >= start
    )

    result = retriever.search(
        SearchFilters(
            district="존재하지않는지역"
        )
    )

    assert result == []

    print("[PASS] TC09 Empty result")

    invalid = [
        {"max_budget": -1},
        {"limit": 0},
        {"limit": 1001},
        {"price_type": "INVALID"},
        {"start_date": end, "end_date": start},
        {"district": " "}
    ]

    for payload in invalid:

        try:

            SearchFilters(**payload)

        except ValueError:

            pass

        else:

            raise AssertionError(payload)

    print("[PASS] TC10 Invalid filters")

    payload = "' OR 1=1 --"

    sql, parameters = retriever.build_query(
        SearchFilters(district=payload)
    )

    assert payload not in sql

    assert payload in parameters

    assert retriever.search(
        SearchFilters(district=payload)
    ) == []

    print("[PASS] TC11 SQL parameter binding")

    limited = retriever.search(
        SearchFilters(limit=5)
    )

    assert len(limited) == min(
        5, len(source)
    )

    assert limited == source[:5]

    print("[PASS] TC12 Limit and ordering")

    print("\n===== RETRIEVER SAMPLE =====")

    sample = retriever.search(
        SearchFilters(
            district="영등포구",
            price_type="FREE",
            category="전시/미술",
            limit=3
        )
    )

    for row in sample:

        print(
            row["event_key"],
            "|", row["title"],
            "|", row["district"],
            "|", row["price_type"]
        )

    print("\n===== TRINO RETRIEVER SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("SQL_PARAMETER_BINDING: PASS")
    print("DATA_FILTER_RECONCILIATION: PASS")
    print("SOURCE_MODIFIED: 0")

    print("[SUCCESS] Trino structured retriever")


if __name__ == "__main__":

    main()
