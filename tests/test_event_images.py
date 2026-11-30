import sys

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

from image_repository import ImageRepository

from image_components import poster_markup


def main():

    repository = ImageRepository()

    for value in (
        None,
        "",
        "javascript:alert(1)",
        "file:///etc/passwd",
        "https://user:password@example.org/a.jpg"
    ):

        assert (
            repository.safe_image_url(value)
            is None
        )

    print("[PASS] TC01 Invalid URL protection")

    valid = (
        "https://example.org/poster.jpg"
    )

    assert (
        repository.safe_image_url(valid)
        == valid
    )

    print("[PASS] TC02 Valid image URL")

    images = repository.get_images([
        "SEOUL_144670",
        "SEOUL_153315"
    ])

    assert len(images) == 2

    print(
        "[PASS] TC03 Live Gold image lookup",
        "| ROWS:", len(images),
        "| URLS:", sum(
            bool(value)
            for value in images.values()
        )
    )

    featured = (
        repository.featured_events(6)
    )

    assert featured

    assert len(featured) <= 6

    assert len({
        row["event_key"]
        for row in featured
    }) == len(featured)

    print(
        "[PASS] TC04 Featured events",
        "| ROWS:", len(featured)
    )

    fallback = poster_markup(
        None,
        "전시/미술"
    )

    assert "🎨" in fallback
    assert "<img" not in fallback

    print("[PASS] TC05 Fallback poster")

    rendered = poster_markup(
        valid,
        "전시/미술"
    )

    assert "<img" in rendered
    assert valid in rendered
    assert 'loading="lazy"' in rendered
    assert 'referrerpolicy="no-referrer"' in rendered

    print("[PASS] TC06 Poster rendering")

    print("\n===== FEATURED EVENT SAMPLE =====")

    for row in featured:

        print(
            row["event_key"],
            "|", row["title"],
            "| IMAGE:",
            "YES" if row["image_url"] else "NO"
        )

    print("\n===== IMAGE INTEGRATION SUMMARY =====")
    print("TEST_CASES: 6")
    print("PASSED: 6")
    print("FAILED: 0")
    print("GOLD_IMAGE_LOOKUP: PASS")
    print("FEATURED_EVENTS: PASS")
    print("IMAGE_URL_VALIDATION: PASS")
    print("FALLBACK_POSTER: PASS")
    print("[SUCCESS] CultureLink image integration")


if __name__ == "__main__":

    main()
