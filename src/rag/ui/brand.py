"""Shared visual mark for CultureLink surfaces."""

from base64 import b64encode
from pathlib import Path


BRAND_ICON = Path(__file__).resolve().parents[3] / "assets" / "culturelink-icon.svg"
BRAND_MARK = BRAND_ICON.read_text(encoding="utf-8")
BRAND_ICON_URL = "data:image/svg+xml;base64," + b64encode(BRAND_MARK.encode("utf-8")).decode("ascii")
