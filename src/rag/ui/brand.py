"""Shared visual mark for CultureLink surfaces."""

from pathlib import Path


BRAND_ICON = Path(__file__).resolve().parents[3] / "assets" / "culturelink-icon.svg"
BRAND_MARK = BRAND_ICON.read_text(encoding="utf-8")
