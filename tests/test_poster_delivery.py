import sys

from io import BytesIO
from unittest.mock import patch

from PIL import Image

sys.path.insert(0, "src/rag")

from image_repository import ImageRepository

from image_components import (
    validate_download_url,
    load_poster_bytes,
    render_poster,
    resolve_image_url,
    POSTER_SIZE
)

from rag_chain import RagChain


def main():

    # TC01: 외부 URL 접속 제한

    invalid_urls = (
        "http://culture.seoul.go.kr/image.jpg",
        "https://example.org/poster.jpg",
        "http://127.0.0.1/image.jpg",
        "https://culture.seoul.go.kr:8080/cmmn/file/getImage.do",
        "https://culture.seoul.go.kr/unknown",
        "https://culture.seoul.go.kr.example.org/image.jpg"
    )

    for url in invalid_urls:

        assert validate_download_url(url) is None

    print("[PASS] TC01 URL security")

    # TC02: Gold 이미지 조회

    images = ImageRepository().get_images([
        "SEOUL_144670",
        "SEOUL_153315"
    ])

    assert len(images) == 2

    assert all(
        validate_download_url(url)
        for url in images.values()
    )

    print("[PASS] TC02 Gold image lookup")

    # TC03: 실제 다운로드 및 이미지 변환

    for key, url in images.items():

        content = load_poster_bytes(url)

        with Image.open(
            BytesIO(content)
        ) as image:

            image.load()

            assert image.size == POSTER_SIZE

            assert image.format == "JPEG"

        print(
            "[PASS] TC03 Poster conversion",
            "| EVENT:", key,
            "| BYTES:", len(content)
        )

    # TC04: 실제 RAG 추천 결과

    result = RagChain().answer(
        "영등포구 무료 전시 추천해줘",
        top_k=3
    )

    assert result["status"] == "SUCCESS"

    assert result["sources"]

    print(
        "[PASS] TC04 Live RAG",
        "| RESULTS:", len(result["sources"])
    )

    # TC05: 실제 이미지 바이너리 전달

    rendered = 0

    for source in result["sources"]:

        url = resolve_image_url(source)

        assert url

        with patch(
            "image_components.st.image"
        ) as component:

            assert render_poster(source)

            assert component.call_count == 1

            content = component.call_args.args[0]

            assert isinstance(content, bytes)

            with Image.open(
                BytesIO(content)
            ) as image:

                image.load()

                assert image.size == POSTER_SIZE

            rendered += 1

            print(
                "[PASS] TC05 Chat poster",
                "| EVENT:", source["event_key"],
                "| BYTES:", len(content)
            )

    assert rendered == len(
        result["sources"]
    )

    # TC06: 이미지 캐시

    load_poster_bytes.clear()

    url = next(iter(images.values()))

    with patch(
        "image_components.download_image",
        return_value=create_fixture()
    ) as downloader:

        first = load_poster_bytes(url)

        second = load_poster_bytes(url)

        assert first == second

        assert downloader.call_count == 1

    load_poster_bytes.clear()

    print("[PASS] TC06 Image cache")

    # TC07: 다운로드 실패 시 기본 이미지

    with patch(
        "image_components.load_poster_bytes",
        side_effect=ValueError("TEST_FAILURE")
    ):

        with patch(
            "image_components.st.markdown"
        ) as fallback:

            assert not render_poster(
                result["sources"][0]
            )

            assert fallback.call_count == 1

    print("[PASS] TC07 Fallback poster")

    print("\n===== POSTER DELIVERY SUMMARY =====")

    print("TEST_CASES: 7")
    print("PASSED: 7")
    print("FAILED: 0")

    print("RAG_SOURCES:", len(result["sources"]))
    print("RENDERED_POSTERS:", rendered)

    print("IMAGE_BINARY_DELIVERY: PASS")
    print("POSTER_NORMALIZATION: PASS")
    print("CACHE: PASS")
    print("URL_SECURITY: PASS")
    print("FALLBACK: PASS")

    print("[SUCCESS] Poster delivery validation")


def create_fixture():

    output = BytesIO()

    Image.new(
        "RGB",
        (540, 763),
        "#E45B39"
    ).save(
        output,
        format="JPEG"
    )

    return output.getvalue()


if __name__ == "__main__":

    main()
