import logging

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import streamlit as st

from feature_repository import FeatureRepository
from context_builder import ContextBuilder


LOGGER = logging.getLogger(__name__)

PAGE_SIZE = 12

PRICE_TYPES = {
    "전체": None,
    "무료": "FREE",
    "유료": "PAID",
    "요금 확인 필요": "CHECK_REQUIRED"
}

BUDGETS = (
    None,
    10000,
    20000,
    30000,
    50000,
    100000
)


def today_kst():
    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).date()


def default_filters():
    today = today_kst()

    return {
        "keyword": "",
        "district": None,
        "category": None,
        "price_type": None,
        "max_budget": None,
        "start_date": today.isoformat(),
        "end_date": (
            today + timedelta(days=30)
        ).isoformat()
    }


def normalize_filters(filters):
    keyword = filters.get("keyword", "")

    if not isinstance(keyword, str):
        raise ValueError("INVALID_KEYWORD")

    keyword = keyword.strip()

    if len(keyword) > 100:
        raise ValueError("KEYWORD_TOO_LONG")

    result = {"keyword": keyword}

    for name in ("district", "category"):
        value = filters.get(name)

        if value is not None:
            if (
                not isinstance(value, str)
                or not value.strip()
                or len(value) > 100
            ):
                raise ValueError("INVALID_FILTER")

            value = value.strip()

        result[name] = value

    price_type = filters.get("price_type")

    if price_type not in PRICE_TYPES.values():
        raise ValueError("INVALID_PRICE_TYPE")

    result["price_type"] = price_type

    budget = filters.get("max_budget")

    if budget is not None:
        if (
            type(budget) is not int
            or not 0 <= budget <= 10000000
        ):
            raise ValueError("INVALID_BUDGET")

    result["max_budget"] = budget

    start = date.fromisoformat(
        filters["start_date"]
    )

    end = date.fromisoformat(
        filters["end_date"]
    )

    if start < today_kst():
        raise ValueError("PAST_START_DATE")

    if end < start:
        raise ValueError("INVALID_DATE_RANGE")

    result["start_date"] = start.isoformat()
    result["end_date"] = end.isoformat()

    return result


def build_query(filters, page=0):
    filters = normalize_filters(filters)

    if (
        type(page) is not int
        or not 0 <= page <= 1000
    ):
        raise ValueError("INVALID_PAGE")

    conditions = [
        """
        end_date >= CAST(
            current_timestamp
            AT TIME ZONE 'Asia/Seoul'
            AS DATE
        )
        """,
        "end_date >= CAST(? AS DATE)",
        "start_date <= CAST(? AS DATE)"
    ]

    parameters = [
        filters["start_date"],
        filters["end_date"]
    ]

    if filters["keyword"]:
        conditions.append(
            "strpos(lower(title), lower(?)) > 0"
        )

        parameters.append(
            filters["keyword"]
        )

    for name in ("district", "category"):
        if filters[name]:
            conditions.append(
                f"{name} = ?"
            )

            parameters.append(
                filters[name]
            )

    if filters["price_type"]:
        conditions.append(
            "price_type = ?"
        )

        parameters.append(
            filters["price_type"]
        )

    if filters["max_budget"] is not None:
        conditions.extend([
            "is_price_searchable = TRUE",
            "max_price IS NOT NULL",
            "max_price <= ?"
        ])

        parameters.append(
            filters["max_budget"]
        )

    where = " AND ".join(conditions)

    offset = page * PAGE_SIZE

    sql = f"""
        SELECT
            event_key,
            title,
            district,
            category,
            venue,
            CAST(start_date AS VARCHAR) AS start_date,
            CAST(end_date AS VARCHAR) AS end_date,
            price_type,
            min_price,
            max_price,
            fee_text,
            is_price_searchable,
            official_url,
            source_url,
            image_url,
            CAST(as_of_date AS VARCHAR) AS as_of_date
        FROM cultureflow.gold.event_recommendation
        WHERE {where}
        ORDER BY start_date, event_key
        OFFSET {offset}
        LIMIT {PAGE_SIZE + 1}
    """

    return sql, parameters


def search_events(
    filters,
    page=0,
    repository=None
):
    sql, parameters = build_query(
        filters,
        page
    )

    repository = (
        repository or FeatureRepository()
    )

    rows = repository.execute(
        sql,
        parameters
    )

    has_next = len(rows) > PAGE_SIZE

    events = []

    for row in rows[:PAGE_SIZE]:
        event = dict(row)

        event["price"] = (
            ContextBuilder.format_price(row)
        )

        events.append(event)

    return events, has_next


def load_facets():
    rows = FeatureRepository().execute(
        """
        SELECT DISTINCT district, category
        FROM cultureflow.gold.event_recommendation
        WHERE end_date >= CAST(
            current_timestamp
            AT TIME ZONE 'Asia/Seoul'
            AS DATE
        )
        """
    )

    return {
        "districts": sorted({
            row["district"]
            for row in rows
            if row.get("district")
        }),
        "categories": sorted({
            row["category"]
            for row in rows
            if row.get("category")
        })
    }


def budget_label(value):
    if value is None:
        return "예산 제한 없음"

    return f"{value:,}원 이하"


def option_label(value):
    return value or "전체"


def change_page(direction):
    page = st.session_state.get(
        "explore_page", 0
    )

    st.session_state.explore_page = max(
        0,
        page + direction
    )


def render_filters(facets):
    today = today_kst()

    applied = st.session_state.explore_filters

    districts = [None] + facets["districts"]
    categories = [None] + facets["categories"]

    district_default = applied.get("district")

    category_default = applied.get("category")

    if district_default not in districts:
        district_default = None

    if category_default not in categories:
        category_default = None

    price_default = next(
        (
            label
            for label, value in PRICE_TYPES.items()
            if value == applied.get("price_type")
        ),
        "전체"
    )

    budget_default = applied.get("max_budget")

    if budget_default not in BUDGETS:
        budget_default = None

    start_default = max(
        today,
        date.fromisoformat(applied["start_date"])
    )

    end_default = max(
        start_default,
        date.fromisoformat(applied["end_date"])
    )

    with st.form("cl_explore_filters"):
        keyword = st.text_input(
            "행사명 검색",
            value=applied.get("keyword", ""),
            placeholder="전시, 공연, 축제 등을 검색하세요.",
            max_chars=100,
            key="explore_keyword"
        )

        left, middle, right = st.columns(3)

        with left:
            district = st.selectbox(
                "지역",
                districts,
                index=districts.index(district_default),
                format_func=option_label,
                key="explore_district"
            )

        with middle:
            category = st.selectbox(
                "카테고리",
                categories,
                index=categories.index(category_default),
                format_func=option_label,
                key="explore_category"
            )

        with right:
            price = st.selectbox(
                "관람료",
                list(PRICE_TYPES),
                index=list(PRICE_TYPES).index(price_default),
                key="explore_price"
            )

        left, middle, right = st.columns(3)

        with left:
            start = st.date_input(
                "시작일",
                value=start_default,
                min_value=today,
                key="explore_start"
            )

        with middle:
            end = st.date_input(
                "종료일",
                value=end_default,
                min_value=today,
                key="explore_end"
            )

        with right:
            budget = st.selectbox(
                "최대 예산",
                BUDGETS,
                index=BUDGETS.index(budget_default),
                format_func=budget_label,
                key="explore_budget"
            )

        submitted = st.form_submit_button(
            "검색하기",
            icon=":material/search:",
            type="primary",
            width="stretch"
        )

    if not submitted:
        return True

    filters = {
        "keyword": keyword,
        "district": district,
        "category": category,
        "price_type": PRICE_TYPES[price],
        "max_budget": budget,
        "start_date": start.isoformat(),
        "end_date": end.isoformat()
    }

    try:
        filters = normalize_filters(filters)

    except ValueError:
        st.warning(
            "시작일과 종료일을 확인해주세요. "
            "검색 종료일은 시작일보다 빠를 수 없습니다."
        )
        return False

    st.session_state.explore_filters = filters
    st.session_state.explore_page = 0

    return True


def render_explore(render_event):
    st.html(
        '<div class="cl-chat-heading">'
        '<h2>문화생활 둘러보기</h2>'
        '<p>원하는 조건에 맞는 문화생활을 '
        '찾아보세요.</p>'
        '</div>'
    )

    if "explore_filters" not in st.session_state:
        st.session_state.explore_filters = (
            default_filters()
        )

    if "explore_page" not in st.session_state:
        st.session_state.explore_page = 0

    try:
        facets = load_facets()

    except Exception as error:
        LOGGER.warning(
            "Explore facets failed: %s",
            type(error).__name__
        )

        st.error(
            "검색 조건을 불러오지 못했습니다."
        )
        return

    if not render_filters(facets):
        return

    filters = dict(
        st.session_state.explore_filters
    )

    page = st.session_state.explore_page

    try:
        with st.spinner(
            "조건에 맞는 문화생활을 찾고 있어요..."
        ):
            events, has_next = search_events(
                filters,
                page
            )

    except ValueError:
        st.warning(
            "검색 기간이 지났거나 "
            "검색 조건이 올바르지 않습니다. "
            "조건을 다시 설정해주세요."
        )
        return

    except Exception as error:
        LOGGER.warning(
            "Explore search failed: %s",
            type(error).__name__
        )

        st.error(
            "문화생활 검색 중 문제가 발생했습니다. "
            "잠시 후 다시 시도해주세요."
        )
        return

    st.caption(
        f"검색 결과 · {page + 1}페이지"
    )

    if not events:
        st.info(
            "조건에 맞는 문화행사가 없어요. "
            "지역, 날짜 또는 예산을 변경해보세요."
        )

    for rank, event in enumerate(
        events,
        start=page * PAGE_SIZE + 1
    ):
        render_event(
            event,
            None,
            rank,
            f"explore_{page}"
        )

    left, right = st.columns(2)

    with left:
        st.button(
            "이전 페이지",
            key="explore_previous",
            disabled=page == 0,
            width="stretch",
            on_click=change_page,
            args=(-1,)
        )

    with right:
        st.button(
            "다음 페이지",
            key="explore_next",
            disabled=not has_next,
            width="stretch",
            on_click=change_page,
            args=(1,)
        )

    st.caption(
        "최대 예산 검색은 관람료가 확인된 "
        "행사를 대상으로 합니다."
    )
