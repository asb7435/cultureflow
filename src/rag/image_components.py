import html
import logging

from io import BytesIO
from urllib.parse import urlsplit

import requests
import streamlit as st

from PIL import Image, ImageOps

from image_repository import ImageRepository
from context_builder import ContextBuilder


LOGGER = logging.getLogger(__name__)

ALLOWED_HOST = "culture.seoul.go.kr"

ALLOWED_PATH = "/cmmn/file/getImage.do"

MAX_BYTES = 8 * 1024 * 1024

MAX_PIXELS = 16_000_000

POSTER_SIZE = (600, 800)

FALLBACK_ICONS = {
    "전시/미술": "🎨",
    "뮤지컬/오페라": "🎭",
    "클래식": "🎻",
    "연극": "🎭",
    "국악": "🎵",
    "무용": "🩰",
    "영화": "🎬"
}


# ==========================================
# 1. Image Repository
# ==========================================

@st.cache_data(
    ttl=300,
    max_entries=512,
    show_spinner=False
)
def load_event_images(event_keys):

    try:

        return ImageRepository().get_images(
            event_keys
        )

    except Exception as error:

        LOGGER.warning(
            "Image lookup failed: %s",
            type(error).__name__
        )

        return {}


@st.cache_data(
    ttl=300,
    max_entries=4,
    show_spinner=False
)
def load_featured_events():

    try:

        return ImageRepository().featured_events(6)

    except Exception as error:

        LOGGER.warning(
            "Featured lookup failed: %s",
            type(error).__name__
        )

        return []


# ==========================================
# 2. URL Security
# ==========================================

def validate_download_url(url):

    url = ImageRepository.safe_image_url(url)

    if not url:
        return None

    try:

        parsed = urlsplit(url)

        if parsed.scheme != "https":
            return None

        if parsed.hostname != ALLOWED_HOST:
            return None

        if parsed.port not in (None, 443):
            return None

        if parsed.path != ALLOWED_PATH:
            return None

        if parsed.fragment:
            return None

        return url

    except ValueError:

        return None


def resolve_image_url(source):

    url = validate_download_url(
        source.get("image_url")
    )

    if url:
        return url

    images = load_event_images(
        (source["event_key"],)
    )

    return validate_download_url(
        images.get(source["event_key"])
    )


# ==========================================
# 3. Download Original Image
# ==========================================

def download_image(url):

    url = validate_download_url(url)

    if not url:

        raise ValueError(
            "IMAGE_URL_NOT_ALLOWED"
        )

    headers = {
        "User-Agent": (
            "CultureLink-Portfolio/1.0"
        ),
        "Accept": "image/*"
    }

    content = bytearray()

    with requests.Session() as session:

        session.trust_env = False

        with session.get(
            url,
            headers=headers,
            timeout=(4, 8),
            stream=True,
            allow_redirects=False
        ) as response:

            if response.status_code != 200:

                raise ValueError(
                    f"HTTP_{response.status_code}"
                )

            content_type = response.headers.get(
                "Content-Type", ""
            ).lower()

            if not content_type.startswith(
                "image/"
            ):

                raise ValueError(
                    "INVALID_CONTENT_TYPE"
                )

            for chunk in response.iter_content(
                chunk_size=65536
            ):

                content.extend(chunk)

                if len(content) > MAX_BYTES:

                    raise ValueError(
                        "IMAGE_TOO_LARGE"
                    )

    if not content:

        raise ValueError(
            "EMPTY_IMAGE"
        )

    return bytes(content)


# ==========================================
# 4. Poster Normalization
# ==========================================

def normalize_poster(content):

    with Image.open(
        BytesIO(content)
    ) as image:

        if image.format not in {
            "JPEG", "PNG", "WEBP", "GIF"
        }:

            raise ValueError(
                "UNSUPPORTED_IMAGE_FORMAT"
            )

        if (
            image.width * image.height
            > MAX_PIXELS
        ):

            raise ValueError(
                "IMAGE_PIXEL_LIMIT"
            )

        image.load()

        image = ImageOps.exif_transpose(
            image
        ).convert("RGBA")

        # 포스터가 잘리지 않도록
        # 원본 종횡비를 유지한다.

        image.thumbnail(
            POSTER_SIZE,
            Image.Resampling.LANCZOS
        )

        canvas = Image.new(
            "RGB",
            POSTER_SIZE,
            "#F8F3EF"
        )

        x = (
            POSTER_SIZE[0] - image.width
        ) // 2

        y = (
            POSTER_SIZE[1] - image.height
        ) // 2

        canvas.paste(
            image,
            (x, y),
            image.getchannel("A")
        )

        output = BytesIO()

        canvas.save(
            output,
            format="JPEG",
            quality=88,
            optimize=True
        )

        return output.getvalue()


# ==========================================
# 5. Image Cache
# ==========================================

@st.cache_data(
    ttl=3600,
    max_entries=128,
    show_spinner=False
)
def load_poster_bytes(url):

    original = download_image(url)

    return normalize_poster(original)


# ==========================================
# 6. Poster Rendering
# ==========================================

def poster_markup(url, category):

    icon = html.escape(
        FALLBACK_ICONS.get(
            category,
            "🎟️"
        )
    )

    return f"""
    <div style="
        width:100%;
        aspect-ratio:3/4;
        border-radius:14px;
        background:#F8EEE7;
        display:flex;
        align-items:center;
        justify-content:center;
        font-size:44px;
    ">{icon}</div>
    """


def render_poster(source):

    url = resolve_image_url(source)

    if url:

        try:

            image_bytes = load_poster_bytes(
                url
            )

            st.image(
                image_bytes,
                width="stretch"
            )

            return True

        except Exception as error:

            LOGGER.warning(
                "Poster failed | event=%s | error=%s",
                source["event_key"],
                type(error).__name__
            )

    st.markdown(
        poster_markup(
            None,
            source.get("category")
        ),
        unsafe_allow_html=True
    )

    return False


# ==========================================
# 7. Featured Events
# ==========================================

def render_featured_events():

    events = load_featured_events()

    if not events:
        st.caption(
            "지금 표시할 추천 행사가 없어요. "
            "검색창이나 둘러보기를 이용해주세요."
        )
        return

    st.divider()

    st.subheader(
        "지금 즐길 수 있는 문화생활"
    )

    st.caption(
        "새로운 문화생활을 발견해 보세요."
    )

    for offset in range(
        0, len(events), 3
    ):

        columns = st.columns(3)

        for column, row in zip(
            columns,
            events[offset:offset + 3]
        ):

            with column:

                with st.container(border=True):

                    render_poster(row)

                    st.caption(
                        row.get("category")
                        or "문화행사"
                    )

                    st.text(row["title"])

                    st.caption(
                        row.get("district")
                        or "지역 확인 필요"
                    )

                    st.text(
                        ContextBuilder.format_price(
                            row
                        )
                    )

                    url = (
                        ContextBuilder.safe_url(
                            row.get("official_url")
                        )
                        or ContextBuilder.safe_url(
                            row.get("source_url")
                        )
                    )

                    if url:

                        st.link_button(
                            "행사 안내",
                            url,
                            width="stretch"
                        )
