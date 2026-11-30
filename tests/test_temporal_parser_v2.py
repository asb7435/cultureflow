import sys
import json

from pathlib import Path
from datetime import date, datetime
from zoneinfo import ZoneInfo
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "src/rag")
)

from query_parser import (
    QueryParser,
    QueryParseError
)

from rag_chain import RagChain
from feature_repository import FeatureRepository
from trino_retriever import TrinoRetriever

REPORT = (
    ROOT
    / "docs/profiling"
    / "temporal_parser_v2_report.json"
)

TODAY = date(2026, 11, 30)

parser = QueryParser()


def check_dates(
    question,
    expected_start,
    expected_end,
    today=TODAY
):

    parsed = parser.parse(
        question,
        today=today
    )

    actual = (
        parsed.filters.start_date,
        parsed.filters.end_date
    )

    expected = (
        date.fromisoformat(expected_start)
        if expected_start else None,

        date.fromisoformat(expected_end)
        if expected_end else None
    )

    assert actual == expected, (
        question, actual, expected
    )

    assert not parsed.warnings, (
        question, parsed.warnings
    )


def check_error(
    question,
    expected_code,
    today=TODAY
):

    try:

        parser.parse(
            question,
            today=today
        )

    except QueryParseError as error:

        assert str(error) == expected_code, (
            question, str(error), expected_code
        )

    else:

        raise AssertionError(
            "EXPECTED_PARSE_ERROR: " + question
        )


def main():

    results = []

    def test(name, function):

        try:

            function()

        except Exception as error:

            results.append({
                "name": name,
                "status": "FAIL",
                "error_type": type(error).__name__
            })

            print("[FAIL]", name)

            if isinstance(error, AssertionError):
                print("DETAIL:", str(error))

        else:

            results.append({
                "name": name,
                "status": "PASS"
            })

            print("[PASS]", name)

    print("===== TEMPORAL PARSER V2 VALIDATION =====")

    cases = [
        ("No date", "문화행사 추천", None, None),
        ("Today", "오늘 문화행사 추천",
         "2026-11-30", "2026-11-30"),
        ("Tomorrow", "내일 문화행사 추천",
         "2026-12-01", "2026-12-01"),
        ("Day after tomorrow", "모레 전시 추천",
         "2026-12-02", "2026-12-02"),
        ("This week", "이번 주 전시 추천",
         "2026-11-30", "2026-12-06"),
        ("Next week", "다음 주 전시 추천",
         "2026-12-07", "2026-12-13"),
        ("Week after next", "다다음 주 전시 추천",
         "2026-12-14", "2026-12-20"),
        ("This weekend", "이번 주말 전시 추천",
         "2026-12-05", "2026-12-06"),
        ("Next weekend", "다음 주말 전시 추천",
         "2026-12-12", "2026-12-13"),
        ("This month", "이번 달 전시 추천",
         "2026-11-30", "2026-11-30"),
        ("Next month", "다음 달 전시 추천",
         "2026-12-01", "2026-12-31"),
        ("Month after next", "다다음 달 전시 추천",
         "2027-01-01", "2027-01-31"),
        ("Explicit month", "2026년 12월 행사",
         "2026-12-01", "2026-12-31"),
        ("Korean full date", "2026년 12월 25일 행사",
         "2026-12-25", "2026-12-25"),
        ("Korean short date", "12월 25일 행사",
         "2026-12-25", "2026-12-25"),
        ("ISO date", "2026-12-25 행사",
         "2026-12-25", "2026-12-25"),
        ("ISO date range", "2026-12-01~2026-12-10 행사",
         "2026-12-01", "2026-12-10"),
        ("Korean date range",
         "2026년 12월 1일부터 12월 10일까지 전시",
         "2026-12-01", "2026-12-10"),
        ("Year boundary",
         "2026년 12월 31일부터 2027년 1월 2일까지",
         "2026-12-31", "2027-01-02"),
        ("Month range",
         "2026년 12월부터 2027년 1월까지 행사",
         "2026-12-01", "2027-01-31")
    ]

    for name, query, start, end in cases:

        test(
            name,
            lambda q=query, s=start, e=end:
                check_dates(q, s, e)
        )

    errors = [
        ("Historical 1900",
         "1900년 1월에 진행된 행사 추천해 줘",
         "PAST_DATE_RANGE"),
        ("Historical 2020",
         "2020년 5월 문화행사 추천",
         "PAST_DATE_RANGE"),
        ("Yesterday",
         "어제 진행된 행사 추천",
         "PAST_DATE_RANGE"),
        ("Day before yesterday",
         "그저께 전시 추천",
         "PAST_DATE_RANGE"),
        ("Invalid Korean date",
         "2026년 2월 30일 행사",
         "INVALID_EXPLICIT_DATE"),
        ("Invalid ISO date",
         "2026-12-32 행사",
         "INVALID_EXPLICIT_DATE"),
        ("Invalid month",
         "2026년 13월 행사",
         "INVALID_EXPLICIT_DATE"),
        ("Reversed range",
         "2026-12-20~2026-12-10 행사",
         "REVERSED_DATE_RANGE"),
        ("Ambiguous dates",
         "12월 1일 또는 12월 3일 행사",
         "AMBIGUOUS_DATE_RANGE"),
        ("Mixed dates",
         "내일 2026-12-25 행사",
         "MIXED_DATE_EXPRESSIONS"),
        ("Unsupported weekday",
         "금요일 전시 추천",
         "UNSUPPORTED_DATE_EXPRESSION"),
        ("Unsupported relative duration",
         "3일 후 전시 추천",
         "UNSUPPORTED_DATE_EXPRESSION"),
        ("Unsupported year",
         "2027년 행사 추천",
         "UNSUPPORTED_DATE_EXPRESSION"),
        ("Unsupported extra date",
         "12월 25일 금요일 전시",
         "UNSUPPORTED_DATE_EXPRESSION")
    ]

    for name, query, code in errors:

        test(
            name,
            lambda q=query, c=code:
                check_error(q, c)
        )

    test(
        "Leap year",
        lambda: check_dates(
            "2028년 2월 29일 행사",
            "2028-02-29",
            "2028-02-29",
            date(2028, 2, 1)
        )
    )

    test(
        "Partial current week",
        lambda: check_dates(
            "이번 주 전시",
            "2026-12-03",
            "2026-12-06",
            date(2026, 12, 3)
        )
    )

    def combined_filters():

        parsed = parser.parse(
            "종로구에서 2026년 12월 무료 전시 추천",
            today=TODAY
        )

        filters = parsed.filters

        assert filters.district == "종로구"
        assert filters.category == "전시/미술"
        assert filters.price_type == "FREE"
        assert filters.start_date == date(2026, 12, 1)
        assert filters.end_date == date(2026, 12, 31)

        assert not parsed.warnings

    test(
        "Combined temporal and structured filters",
        combined_filters
    )

    def budget_regression():

        parsed = parser.parse(
            "2만원 이하 전시 추천",
            today=TODAY
        )

        assert parsed.filters.max_budget == 20000
        assert parsed.filters.category == "전시/미술"
        assert parsed.filters.start_date is None
        assert not parsed.warnings

    test("Budget regression", budget_regression)

    def warning_regression():

        parsed = parser.parse(
            "12월 25일 오후 전시 추천",
            today=TODAY
        )

        assert (
            "TIME_OF_DAY_UNSUPPORTED"
            in parsed.warnings
        )

    test(
        "Non-temporal warning preservation",
        warning_regression
    )

    def rag_fail_closed():

        ranker = Mock()

        ranker.recommend.side_effect = (
            AssertionError(
                "RETRIEVAL_MUST_NOT_BE_CALLED"
            )
        )

        chain = RagChain(
            ranker=ranker
        )

        for question in (
            "1900년 1월 문화행사 추천",
            "2026년 2월 30일 전시 추천",
            "금요일 전시 추천",
            "어제 문화행사 추천"
        ):

            result = chain.answer(
                question=question,
                user_id=None,
                top_k=3
            )

            assert (
                result["status"]
                == "CLARIFICATION_REQUIRED"
            )

            assert not result.get("sources")

        ranker.recommend.assert_not_called()

    test(
        "RAG fail-closed temporal guard",
        rag_fail_closed
    )

    def trino_date_parameters():

        parsed = parser.parse(
            "2026년 12월 25일 전시 추천",
            today=TODAY
        )

        retriever = TrinoRetriever()

        sql, parameters = (
            retriever.build_query(
                parsed.filters
            )
        )

        assert "start_date <= ?" in sql

        assert parameters.count(
            date(2026, 12, 25)
        ) >= 2

    test(
        "Trino temporal SQL parameters",
        trino_date_parameters
    )

    def live_trino_overlap():

        repository = FeatureRepository()

        rows = repository.execute(
            """
            SELECT COUNT(*) AS row_count
            FROM cultureflow.gold.event_recommendation
            WHERE start_date <= DATE '1900-01-31'
              AND end_date >= DATE '1900-01-01'
            """
        )

        assert int(rows[0]["row_count"]) == 0

    test(
        "Live historical Gold coverage",
        live_trino_overlap
    )

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    status = (
        "PASS"
        if failed == 0
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-052-06-B-02",
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "reference_date": TODAY.isoformat(),
        "results": results,
        "temporal_parser_version": "2.0",
        "past_date_policy": "REJECT",
        "unsupported_date_policy": "FAIL_CLOSED",
        "missing_year_policy": "CURRENT_YEAR",
        "image_rebuilt": False,
        "container_regression_verified": False,
        "database_modified": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== TEMPORAL PARSER V2 SUMMARY =====")
    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("PAST_DATE_POLICY: REJECT")
    print("UNSUPPORTED_DATE_POLICY: FAIL_CLOSED")
    print("IMAGE_REBUILT: False")
    print("CONTAINER_REGRESSION_VERIFIED: False")
    print("DATABASE_MODIFIED: False")
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "TEMPORAL_REGRESSION_FAILED"
        )

    print("[SUCCESS] TASK-052-06-B-02")


if __name__ == "__main__":
    main()
