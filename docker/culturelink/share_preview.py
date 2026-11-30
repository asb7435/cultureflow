"""Add social metadata to the public demo's initial Streamlit HTML."""

import re
import shutil
import sys
from base64 import b64encode
from html import escape
from pathlib import Path

import streamlit


def configure_preview(origin):
    if not re.fullmatch(r"https://[A-Za-z0-9.-]+(?::[0-9]+)?", origin):
        raise ValueError("Provide an HTTPS origin without a path or trailing slash.")

    static = Path("/app/src/rag/static")
    static.mkdir(exist_ok=True)
    banner = "culturelink-share.jpg"
    shutil.copyfile(Path("/app/assets") / banner, static / banner)

    title = "컬처링크"
    description = "서울의 전시·공연·축제를 찾아보세요."
    image = f"{origin}/app/static/{banner}"
    properties = {
        "og:type": "website",
        "og:locale": "ko_KR",
        "og:title": title,
        "og:description": description,
        "og:url": f"{origin}/",
        "og:image": image,
        "og:image:type": "image/jpeg",
        "og:image:width": "1200",
        "og:image:height": "630",
        "og:image:alt": "서울의 한옥 마당에서 열리는 야외 전시",
    }
    names = {
        "description": description,
        "twitter:card": "summary_large_image",
        "twitter:title": title,
        "twitter:description": description,
        "twitter:image": image,
    }
    tags = [
        f'<meta {attribute}="{key}" content="{escape(value)}">'
        for attribute, values in (("property", properties), ("name", names))
        for key, value in values.items()
    ]

    template = Path(streamlit.__file__).parent / "static/index.html"
    html = template.read_text(encoding="utf-8")
    if html.count("</head>") != 1 or "<title>Streamlit</title>" not in html:
        raise RuntimeError("Streamlit HTML template changed.")
    html = html.replace("<title>Streamlit</title>", f"<title>{title}</title>", 1)
    icon = b64encode(Path("/app/assets/culturelink-icon.svg").read_bytes()).decode("ascii")
    favicon = 'href="./favicon.png"'
    if favicon not in html:
        raise RuntimeError("Streamlit favicon template changed.")
    html = html.replace(favicon, f'href="data:image/svg+xml;base64,{icon}"', 1)
    html = html.replace("</head>", "\n".join(tags) + "\n</head>", 1)
    template.write_text(html, encoding="utf-8")


if __name__ == "__main__":
    configure_preview(sys.argv[1])
