import re
import calendar

from datetime import date, timedelta


class TemporalParseError(ValueError):
    pass


ISO_PATTERN = re.compile(
    r"(?<!\d)\d{4}-\d{1,2}-\d{1,2}(?!\d)"
)

KOREAN_PATTERN = re.compile(
    r"(?:(?P<year>\d{4})\s*년\s*)?"
    r"(?P<month>\d{1,2})\s*월"
    r"(?:\s*(?P<day>\d{1,2})\s*일)?"
)

RELATIVE_PATTERNS = (
    ("다다음 주말", r"다다음\s*주말"),
    ("다음 주말", r"(?<!다)다음\s*주말"),
    ("이번 주말", r"이번\s*주말"),
    ("다다음 주", r"다다음\s*주(?!말)"),
    ("다음 주", r"(?<!다)다음\s*주(?!말)"),
    ("이번 주", r"이번\s*주(?!말)"),
    ("다다음 달", r"다다음\s*달"),
    ("다음 달", r"(?<!다)다음\s*달"),
    ("이번 달", r"이번\s*달"),
    ("지난달", r"지난\s*달"),
    ("지난주", r"지난\s*주"),
    ("그저께", r"그저께"),
    ("어제", r"어제"),
    ("모레", r"모레"),
    ("내일", r"내일"),
    ("오늘", r"오늘")
)

RANGE_PATTERN = re.compile(
    r"^\s*(?:부터|에서|~|～|–|—|-)\s*$"
)

UNSUPPORTED_PATTERN = re.compile(
    r"\d{4}\s*년|"
    r"\d{1,2}\s*월|"
    r"\d{1,2}\s*일|"
    r"\d{4}-\d|"
    r"올해|내년|작년|"
    r"다음달|지난달|"
    r"평일|주말|"
    r"월요일|화요일|수요일|목요일|"
    r"금요일|토요일|일요일|"
    r"며칠\s*후|"
    r"\d+\s*일\s*(?:후|전|뒤)|"
    r"\d+\s*주\s*(?:후|전|뒤)|"
    r"\d+\s*개월\s*(?:후|전|뒤)"
)


def month_bounds(year, month):

    try:

        last_day = calendar.monthrange(
            year, month
        )[1]

        return (
            date(year, month, 1),
            date(year, month, last_day)
        )

    except ValueError as error:

        raise TemporalParseError(
            "INVALID_EXPLICIT_DATE"
        ) from error


def shifted_month(today, offset):

    index = (
        today.year * 12
        + today.month - 1
        + offset
    )

    year, month_index = divmod(index, 12)

    return month_bounds(
        year, month_index + 1
    )


def week_bounds(today, offset):

    monday = today - timedelta(
        days=today.weekday()
    )

    monday += timedelta(weeks=offset)

    return monday, monday + timedelta(days=6)


def relative_bounds(label, today):

    day_offsets = {
        "그저께": -2,
        "어제": -1,
        "오늘": 0,
        "내일": 1,
        "모레": 2
    }

    if label in day_offsets:

        target = today + timedelta(
            days=day_offsets[label]
        )

        return target, target

    if label in {
        "이번 달", "다음 달",
        "다다음 달", "지난달"
    }:

        offsets = {
            "이번 달": 0,
            "다음 달": 1,
            "다다음 달": 2,
            "지난달": -1
        }

        return shifted_month(
            today, offsets[label]
        )

    if label.startswith("다다음"):
        offset = 2

    elif label.startswith("다음"):
        offset = 1

    elif label == "지난주":
        offset = -1

    else:
        offset = 0

    monday, sunday = week_bounds(
        today, offset
    )

    if label.endswith("주말"):
        monday += timedelta(days=5)

    return monday, sunday


def parse_iso(text):

    try:

        year, month, day = map(
            int, text.split("-")
        )

        target = date(year, month, day)

        return target, target

    except ValueError as error:

        raise TemporalParseError(
            "INVALID_EXPLICIT_DATE"
        ) from error


def parse_korean(match, default_year):

    year = (
        int(match.group("year"))
        if match.group("year")
        else default_year
    )

    month = int(match.group("month"))

    day = match.group("day")

    if day is None:

        return month_bounds(year, month)

    try:

        target = date(
            year, month, int(day)
        )

        return target, target

    except ValueError as error:

        raise TemporalParseError(
            "INVALID_EXPLICIT_DATE"
        ) from error


def validate_bounds(start, end, today):

    if start > end:

        raise TemporalParseError(
            "REVERSED_DATE_RANGE"
        )

    if end < today:

        raise TemporalParseError(
            "PAST_DATE_RANGE"
        )

    # Recommendation data covers active and
    # upcoming events only.
    return max(start, today), end


def mask_spans(query, spans):

    characters = list(query)

    for start, end in spans:

        characters[start:end] = (
            " " * (end - start)
        )

    return "".join(characters)


def parse_temporal_dates(query, today):

    explicit = []

    for match in ISO_PATTERN.finditer(query):

        explicit.append({
            "match": match,
            "kind": "ISO"
        })

    for match in KOREAN_PATTERN.finditer(query):

        explicit.append({
            "match": match,
            "kind": "KOREAN"
        })

    explicit.sort(
        key=lambda item: item["match"].start()
    )

    relative = []

    for label, pattern in RELATIVE_PATTERNS:

        for match in re.finditer(pattern, query):

            relative.append({
                "label": label,
                "match": match
            })

    relative.sort(
        key=lambda item: item["match"].start()
    )

    if explicit and relative:

        raise TemporalParseError(
            "MIXED_DATE_EXPRESSIONS"
        )

    if len(explicit) > 2:

        raise TemporalParseError(
            "TOO_MANY_DATES"
        )

    if len(relative) > 1:

        raise TemporalParseError(
            "MULTIPLE_RELATIVE_DATES"
        )

    spans = [
        item["match"].span()
        for item in explicit + relative
    ]

    remaining = mask_spans(query, spans)

    if UNSUPPORTED_PATTERN.search(remaining):

        raise TemporalParseError(
            "UNSUPPORTED_DATE_EXPRESSION"
        )

    if explicit:

        resolved = []

        inherited_year = today.year

        for item in explicit:

            match = item["match"]

            if item["kind"] == "ISO":

                start, end = parse_iso(
                    match.group()
                )

            else:

                start, end = parse_korean(
                    match,
                    inherited_year
                )

            inherited_year = start.year

            resolved.append((start, end))

        if len(explicit) == 2:

            first = explicit[0]["match"]
            second = explicit[1]["match"]

            connector = query[
                first.end():second.start()
            ]

            if not RANGE_PATTERN.fullmatch(
                connector
            ):

                raise TemporalParseError(
                    "AMBIGUOUS_DATE_RANGE"
                )

        start = resolved[0][0]
        end = resolved[-1][1]

    elif relative:

        start, end = relative_bounds(
            relative[0]["label"],
            today
        )

    else:

        return None, None

    return validate_bounds(
        start, end, today
    )
