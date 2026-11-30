import os
from html import escape
from urllib.parse import quote

import streamlit as st

from ui.brand import BRAND_ICON_URL

from image_components import render_featured_events


SHORTCUTS = (
    (
        ":material/palette:",
        "전시·미술",
        "서울에서 볼 만한 미술 전시 추천해줘"
    ),
    (
        ":material/music_note:",
        "공연·음악",
        "서울에서 즐길 수 있는 음악 문화행사 추천해줘"
    ),
    (
        ":material/confirmation_number:",
        "무료 행사",
        "서울 무료 문화행사 추천해줘"
    ),
    (
        ":material/calendar_month:",
        "주말 추천",
        "이번 주말 문화행사 추천해줘"
    ),
    (
        ":material/park:",
        "가족 나들이",
        "가족과 함께 즐길 만한 문화행사 추천해줘"
    ),
    (
        ":material/auto_awesome:",
        "AI·미디어아트",
        "AI 기술과 예술이 결합된 전시 추천해줘"
    )
)

HERO_TITLE = (
    "오늘은 어떤 문화생활을 즐겨볼까요?"
)

SLOGAN = "당신의 취향에 맞는 문화생활"

PLACEHOLDER = (
    "어떤 문화생활을 하고 싶으세요?"
)


def render_hero():

    st.html(
        f"""
        <section class="cl-hero">

            <div class="cl-brand-pill">
                <img src="{BRAND_ICON_URL}" width="30" height="30" alt="">
                <span>컬처링크</span>
            </div>

            <h1 class="cl-hero-title">
                오늘은 어떤
                <span>문화생활</span>을<br>
                즐겨볼까요?
            </h1>

            <p class="cl-hero-description">
                당신의 취향에 맞는 문화생활
            </p>

        </section>
        """
    )


def render_search():

    with st.form(
        "home_search",
        clear_on_submit=True
    ):

        question = st.text_area(
            "문화생활 검색",
            placeholder=PLACEHOLDER,
            label_visibility="collapsed",
            height=95,
            max_chars=2000
        )

        left, right = st.columns([8, 1.5])

        with left:

            st.html(
                '<div class="ai-label">'
                '✦ AI 맞춤 추천'
                '</div>'
            )

        with right:

            submitted = st.form_submit_button(
                "검색",
                icon=":material/arrow_upward:",
                type="primary",
                width="stretch"
            )

    if submitted and question.strip():

        return question.strip()

    return None


def render_shortcuts():

    selected = None

    st.html(
        '<div class="cl-section-label">'
        '이런 문화생활은 어떠세요?'
        '</div>'
    )

    with st.container(
        key="cl_shortcuts"
    ):

        for offset in range(0, len(SHORTCUTS), 3):

            columns = st.columns(3)

            for column, item in zip(
                columns,
                SHORTCUTS[offset:offset + 3]
            ):

                icon, label, prompt = item

                with column:

                    if st.button(
                        label,
                        icon=icon,
                        key="quick_" + label,
                        width="stretch"
                    ):

                        selected = prompt

    return selected


def render_home():

    render_hero()

    selected = render_shortcuts()

    if selected:

        return selected

    question = render_search()

    if question:

        return question

    st.html(
        '<div class="cl-search-hint">'
        '원하는 지역, 날짜, 예산을 함께 알려주면 '
        '더 구체적인 추천을 받을 수 있어요.'
        '</div>'
    )

    with st.container(
        key="cl_featured"
    ):

        render_featured_events()

    producer_name = os.getenv("CULTURELINK_PRODUCER_NAME", "").strip()
    producer_email = os.getenv("CULTURELINK_PRODUCER_EMAIL", "").strip()
    credit = ""
    if producer_name and producer_email:
        address = quote(producer_email, safe="@.+-")
        credit = (
            '<div class="cl-producer-credit">'
            '<div class="cl-producer-byline">'
            '<span>Developer</span>'
            f'<strong>{escape(producer_name)}</strong></div>'
            '<div class="cl-producer-byline cl-producer-contact">'
            '<span>email</span>'
            f'<a href="mailto:{address}">{escape(producer_email)}</a></div></div>'
        )

    st.html(
        '<div class="footer-note">'
        '서울 열린데이터광장 기반 · '
        '개인 맞춤형 문화생활 추천 서비스'
        f'{credit}'
        '</div>'
    )

    return None
