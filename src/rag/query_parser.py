import re

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from search_filters import SearchFilters


DISTRICTS = (
    "강남구", "강동구", "강북구",
    "강서구", "관악구", "광진구",
    "구로구", "금천구", "노원구",
    "도봉구", "동대문구", "동작구",
    "마포구", "서대문구", "서초구",
    "성동구", "성북구", "송파구",
    "양천구", "영등포구", "용산구",
    "은평구", "종로구", "중구",
    "중랑구"
)

DISTRICT_PATTERN = re.compile(
    "|".join(
        sorted(
            DISTRICTS,
            key=len,
            reverse=True
        )
    )
)

CATEGORY_ALIASES = {
    "전시/미술": (
        "전시", "미술전", "미술관"
    ),
    "뮤지컬/오페라": (
        "뮤지컬", "오페라"
    ),
    "클래식": (
        "클래식", "관현악"
    ),
    "연극": (
        "연극",
    ),
    "국악": (
        "국악",
    ),
    "무용": (
        "무용", "발레"
    ),
    "영화": (
        "영화",
    )
}

BUDGET_PATTERN = re.compile(
    r"(?P<amount>"
    r"\d+\s*만\s*\d+\s*천|"
    r"\d+(?:\.\d+)?\s*만|"
    r"\d+\s*천|"
    r"\d[\d,]*"
    r")\s*원?\s*"
    r"(?P<operator>이하|미만|이내)"
)

ISO_DATE_PATTERN = re.compile(
    r"\d{4}-\d{2}-\d{2}"
)


class QueryParseError(ValueError):
    pass


@dataclass(frozen=True)
class ParsedQuery:

    original_query: str

    semantic_query: str

    filters: SearchFilters

    detected_conditions: tuple

    warnings: tuple


class QueryParser:

    @staticmethod
    def validate_query(query):

        if (
            not isinstance(query, str)
            or not query.strip()
        ):
            raise QueryParseError(
                "EMPTY_QUERY"
            )

        if len(query) > 2000:

            raise QueryParseError(
                "QUERY_TOO_LONG"
            )

        return query.strip()

    @staticmethod
    def parse_district(query):

        matches = set(
            DISTRICT_PATTERN.findall(query)
        )

        if len(matches) > 1:

            raise QueryParseError(
                "MULTIPLE_DISTRICTS_UNSUPPORTED"
            )

        return next(iter(matches), None)

    @staticmethod
    def parse_category(query):

        matches = {
            category
            for category, aliases
            in CATEGORY_ALIASES.items()
            if any(
                alias in query
                for alias in aliases
            )
        }

        if len(matches) > 1:

            raise QueryParseError(
                "MULTIPLE_CATEGORIES_UNSUPPORTED"
            )

        return next(iter(matches), None)

    @staticmethod
    def parse_price_type(query):

        if re.search(
            r"무료\s*(?:가\s*아닌|아닌|제외|말고)",
            query
        ):

            return "PAID"

        if re.search(
            r"유료\s*(?:가\s*아닌|아닌|제외|말고)",
            query
        ):

            return "FREE"

        free = "무료" in query
        paid = "유료" in query

        if free and paid:

            raise QueryParseError(
                "AMBIGUOUS_PRICE_TYPE"
            )

        if free:
            return "FREE"

        if paid:
            return "PAID"

        return None

    @staticmethod
    def parse_amount(text):

        from decimal import Decimal

        value = re.sub(
            r"[\s,]",
            "",
            text
        )

        if "만" in value:

            head, tail = value.split(
                "만",
                1
            )

            amount = (
                Decimal(head) * 10000
            )

            if tail:

                if not tail.endswith("천"):

                    raise QueryParseError(
                        "INVALID_AMOUNT"
                    )

                amount += (
                    Decimal(tail[:-1])
                    * 1000
                )

        elif value.endswith("천"):

            amount = (
                Decimal(value[:-1])
                * 1000
            )

        else:

            amount = Decimal(value)

        if amount != amount.to_integral_value():

            raise QueryParseError(
                "NON_INTEGER_AMOUNT"
            )

        return int(amount)

    def parse_budget(self, query):

        matches = list(
            BUDGET_PATTERN.finditer(query)
        )

        if len(matches) > 1:

            raise QueryParseError(
                "MULTIPLE_BUDGETS"
            )

        if not matches:

            return None

        match = matches[0]

        amount = self.parse_amount(
            match.group("amount")
        )

        if match.group("operator") == "미만":

            amount -= 1

        if amount < 0:

            raise QueryParseError(
                "INVALID_BUDGET"
            )

        return amount

    @staticmethod
    def week_bounds(today, week_offset=0):

        monday = today - timedelta(
            days=today.weekday()
        )

        monday += timedelta(
            weeks=week_offset
        )

        return (
            monday,
            monday + timedelta(days=6)
        )

    def parse_dates(self, query, today):

        # Temporal parser V2

        from temporal_parser import (
            parse_temporal_dates,
            TemporalParseError
        )

        try:

            return parse_temporal_dates(
                query, today
            )

        except TemporalParseError as error:

            raise QueryParseError(
                str(error)
            ) from error


    @staticmethod
    def detect_unsupported(query, budget):

        warnings = []



        if re.search(
            r"\d[\d,.]*\s*(?:만|천)?\s*원",
            query
        ) and budget is None:

            warnings.append(
                "UNSUPPORTED_BUDGET_EXPRESSION"
            )

        if re.search(
            r"오전|오후|저녁|새벽|"
            r"\d+\s*시\s*(?:이후|이전)",
            query
        ):

            warnings.append(
                "TIME_OF_DAY_UNSUPPORTED"
            )

        if re.search(
            r"가까운|가까이|근처|도보|"
            r"거리순|현재\s*위치",
            query
        ):

            warnings.append(
                "DISTANCE_FILTER_UNSUPPORTED"
            )

        return tuple(
            dict.fromkeys(warnings)
        )

    def parse(
        self,
        query,
        today=None,
        limit=5
    ):

        query = self.validate_query(query)

        if today is None:

            today = datetime.now(
                ZoneInfo("Asia/Seoul")
            ).date()

        if type(today) is not date:

            raise QueryParseError(
                "INVALID_REFERENCE_DATE"
            )

        district = self.parse_district(
            query
        )

        category = self.parse_category(
            query
        )

        price_type = self.parse_price_type(
            query
        )

        budget = self.parse_budget(
            query
        )

        start, end = self.parse_dates(
            query,
            today
        )

        if (
            price_type == "PAID"
            and budget == 0
        ):

            raise QueryParseError(
                "CONFLICTING_PRICE_CONDITIONS"
            )

        warnings = self.detect_unsupported(
            query,
            budget
        )

        # 부정 조건은 의미가 반전될 수 있으므로
        # 지원하지 않는 표현을 명시한다.
        if re.search(
            r"(?:전시|공연|뮤지컬|연극|"
            r"클래식|국악|무용|영화)"
            r"\s*(?:제외|말고|빼고)",
            query
        ):

            warnings += (
                "CATEGORY_EXCLUSION_UNSUPPORTED",
            )

        filters = SearchFilters(
            district=district,
            category=category,
            price_type=price_type,
            max_budget=budget,
            start_date=start,
            end_date=end,
            limit=limit
        )

        detected = tuple(
            field
            for field in (
                "district",
                "category",
                "price_type",
                "max_budget",
                "start_date",
                "end_date"
            )
            if getattr(filters, field)
            is not None
        )

        # 검색 의도 손실을 막기 위해
        # 원본 자연어를 의미 검색에 전달한다.
        return ParsedQuery(
            original_query=query,
            semantic_query=query,
            filters=filters,
            detected_conditions=detected,
            warnings=warnings
        )
