import sys

from dataclasses import asdict
from datetime import date
from pathlib import Path

sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

from query_parser import (
    QueryParser,
    QueryParseError
)

from trino_retriever import TrinoRetriever


TODAY = date(2026, 11, 29)

parser = QueryParser()


def parse(query):

    return parser.parse(
        query,
        today=TODAY
    )


def check(query, **expected):

    result = parse(query)

    actual = asdict(result.filters)

    for field, value in expected.items():

        assert actual[field] == value, (
            query,
            field,
            actual[field],
            value
        )

    assert result.semantic_query == query.strip()

    return result


def expect_error(query, code):

    try:

        parse(query)

    except QueryParseError as error:

        assert str(error) == code, (
            str(error), code
        )

    else:

        raise AssertionError(
            "EXPECTED_ERROR_NOT_RAISED"
        )


def main():

    # TC01: 복합 자연어 조건

    check(
        "이번 주말 영등포구에서 무료 전시 추천해줘",
        district="영등포구",
        category="전시/미술",
        price_type="FREE",
        start_date=TODAY,
        end_date=TODAY
    )

    print("[PASS] TC01 Combined conditions")

    # TC02: 일반 의미 검색

    result = check(
        "미래 기술과 예술이 결합된 행사",
        district=None,
        category=None,
        price_type=None,
        max_budget=None
    )

    assert not result.detected_conditions

    print("[PASS] TC02 Semantic-only query")

    # TC03: 서울 25개 자치구

    from query_parser import DISTRICTS

    for district in DISTRICTS:

        check(
            f"{district} 행사 추천",
            district=district
        )

    print("[PASS] TC03 Seoul districts 25/25")

    # TC04: 가격 유형

    check(
        "무료 전시",
        price_type="FREE"
    )

    check(
        "유료 연극",
        price_type="PAID"
    )

    check(
        "무료 말고 전시",
        price_type="PAID"
    )

    print("[PASS] TC04 Price type")

    # TC05: 예산 변환

    for expression, expected in (
        ("2만원 이하", 20000),
        ("20,000원 이하", 20000),
        ("1만 5천원 이하", 15000),
        ("1.5만원 이하", 15000),
        ("5천원 이내", 5000),
        ("2만원 미만", 19999)
    ):

        check(
            expression + " 전시",
            max_budget=expected
        )

    print("[PASS] TC05 Korean budget parsing")

    # TC06: 상대 날짜

    check(
        "오늘 전시",
        start_date=TODAY,
        end_date=TODAY
    )

    check(
        "내일 전시",
        start_date=date(2026, 11, 30),
        end_date=date(2026, 11, 30)
    )

    check(
        "모레 전시",
        start_date=date(2026, 12, 1),
        end_date=date(2026, 12, 1)
    )

    print("[PASS] TC06 Relative dates")

    # TC07: 주말 및 월 경계

    check(
        "다음 주말 무료 전시",
        start_date=date(2026, 12, 5),
        end_date=date(2026, 12, 6)
    )

    print("[PASS] TC07 Weekend boundary")

    # TC08: 주간 날짜

    check(
        "다음 주 행사",
        start_date=date(2026, 11, 30),
        end_date=date(2026, 12, 6)
    )

    print("[PASS] TC08 Weekly dates")

    # TC09: 명시적 날짜

    check(
        "2026-12-05부터 2026-12-06까지 전시",
        start_date=date(2026, 12, 5),
        end_date=date(2026, 12, 6)
    )

    print("[PASS] TC09 Explicit dates")

    # TC10: 날짜 오류

    expect_error(
        "2026-02-30 전시",
        "INVALID_EXPLICIT_DATE"
    )

    expect_error(
        "2026-12-10부터 2026-12-01까지",
        "REVERSED_DATE_RANGE"
    )

    expect_error(
        "2026-11-01 전시",
        "PAST_DATE_RANGE"
    )

    print("[PASS] TC10 Invalid dates")

    # TC11: 모호한 복수 조건

    expect_error(
        "마포구 또는 영등포구 전시",
        "MULTIPLE_DISTRICTS_UNSUPPORTED"
    )

    expect_error(
        "전시 또는 연극",
        "MULTIPLE_CATEGORIES_UNSUPPORTED"
    )

    expect_error(
        "무료 또는 유료 전시",
        "AMBIGUOUS_PRICE_TYPE"
    )

    expect_error(
        "유료 0원 이하 전시",
        "CONFLICTING_PRICE_CONDITIONS"
    )

    print("[PASS] TC11 Ambiguous conditions")

    # TC12: 미지원 조건 감지

    result = parse(
        "내일 오후 무료 전시"
    )

    assert (
        "TIME_OF_DAY_UNSUPPORTED"
        in result.warnings
    )

    result = check(
        "12월 5일 무료 전시",
        start_date=date(2026, 12, 5),
        end_date=date(2026, 12, 5)
    )
    assert "KOREAN_DATE_FORMAT_UNSUPPORTED" not in result.warnings

    result = parse(
        "2만원 정도 전시"
    )

    assert (
        "UNSUPPORTED_BUDGET_EXPRESSION"
        in result.warnings
    )

    result = parse(
        "영등포구 근처 전시"
    )

    assert (
        "DISTANCE_FILTER_UNSUPPORTED"
        in result.warnings
    )

    print("[PASS] TC12 Unsupported expressions")

    # TC13: 잘못된 검색어

    expect_error(
        " ",
        "EMPTY_QUERY"
    )

    expect_error(
        "가" * 2001,
        "QUERY_TOO_LONG"
    )

    print("[PASS] TC13 Input validation")

    # TC14: 실제 Gold 데이터 연결
    # 실제 날짜 기준으로 파싱한다.

    result = parser.parse(
        "영등포구 무료 전시 추천해줘"
    )

    assert not result.warnings

    rows = TrinoRetriever().search(
        result.filters
    )

    assert all(
        row["district"] == "영등포구"
        and row["category"] == "전시/미술"
        and row["price_type"] == "FREE"
        for row in rows
    )

    print(
        "[PASS] TC14 Live structured retrieval",
        "| RESULTS:", len(rows)
    )

    print("\n===== PARSER SAMPLE =====")

    sample = parse(
        "다음 주말 영등포구에서 "
        "2만원 이하 전시 추천해줘"
    )

    print("QUERY:", sample.original_query)

    for field, value in asdict(
        sample.filters
    ).items():

        print(
            field.upper() + ":",
            value
        )

    print("WARNINGS:", sample.warnings)

    print("\n===== QUERY PARSER SUMMARY =====")

    print("TEST_CASES: 14")
    print("PASSED: 14")
    print("FAILED: 0")
    print("DISTRICT_COVERAGE: 25/25")
    print("KOREAN_BUDGET_PARSING: PASS")
    print("DATE_BOUNDARY_VALIDATION: PASS")
    print("AMBIGUITY_DETECTION: PASS")
    print("UNSUPPORTED_CONDITION_DETECTION: PASS")
    print("LIVE_RETRIEVAL: PASS")

    print("[SUCCESS] Natural language query parser")


if __name__ == "__main__":

    main()
