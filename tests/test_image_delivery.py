import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from urllib.parse import urlsplit

import requests

from PIL import Image

sys.path.insert(0, "src/rag")

from feature_repository import FeatureRepository
from image_repository import ImageRepository


MAX_BYTES = 8 * 1024 * 1024

TEST_KEYS = (
    "SEOUL_144670",
    "SEOUL_153315",
    "SEOUL_159930",
    "SEOUL_160108",
    "SEOUL_160153",
    "SEOUL_160301",
    "SEOUL_160364",
    "SEOUL_160274"
)


def inspect_image(row):

    url = ImageRepository.safe_image_url(
        row["image_url"]
    )

    result = {
        "event_key": row["event_key"],
        "domain": urlsplit(url).hostname
                  if url else None,
        "status": None,
        "content_type": None,
        "decoded": False,
        "size": None,
        "error": None
    }

    if not url:

        result["error"] = "MISSING_URL"
        return result

    # 진단 대상은 서울시 공식 이미지 서버로 제한한다.
    host = urlsplit(url).hostname.lower()

    if not (
        host == "seoul.go.kr"
        or host.endswith(".seoul.go.kr")
    ):

        result["error"] = "EXTERNAL_DOMAIN_SKIPPED"
        return result

    try:

        with requests.get(
            url,
            timeout=(5, 10),
            stream=True,
            allow_redirects=False,
            headers={
                "User-Agent": "CultureLink-ImageCheck/1.0"
            }
        ) as response:

            result["status"] = response.status_code

            result["content_type"] = (
                response.headers.get(
                    "Content-Type", ""
                )
            )

            if response.status_code != 200:

                result["error"] = (
                    f"HTTP_{response.status_code}"
                )

                return result

            if not result["content_type"].lower().startswith(
                "image/"
            ):

                result["error"] = "NOT_IMAGE"

                return result

            content = bytearray()

            for chunk in response.iter_content(
                chunk_size=65536
            ):

                content.extend(chunk)

                if len(content) > MAX_BYTES:

                    result["error"] = (
                        "IMAGE_TOO_LARGE"
                    )

                    return result

        with Image.open(
            BytesIO(content)
        ) as image:

            result["size"] = image.size

            image.verify()

        result["decoded"] = True

    except Exception as error:

        result["error"] = type(error).__name__

    return result


def main():

    repository = FeatureRepository()

    rows = repository.execute(
        """
        SELECT
            event_key,
            title,
            image_url
        FROM cultureflow.gold.event_recommendation
        ORDER BY event_key
        """
    )

    assert rows, "GOLD_TABLE_EMPTY"

    valid = [
        row for row in rows
        if ImageRepository.safe_image_url(
            row["image_url"]
        )
    ]

    domains = Counter(
        urlsplit(
            row["image_url"].strip()
        ).hostname
        for row in valid
    )

    print("===== GOLD IMAGE PROFILE =====")
    print("TOTAL_EVENTS:", len(rows))
    print("VALID_IMAGE_URLS:", len(valid))
    print(
        "IMAGE_COVERAGE:",
        f"{len(valid)/len(rows)*100:.2f}%"
    )

    print("\n===== IMAGE DOMAINS =====")

    for domain, count in domains.most_common():

        print(domain, "|", count)

    selected = [
        row for row in rows
        if row["event_key"] in TEST_KEYS
    ]

    print("\n===== IMAGE DELIVERY TEST =====")

    with ThreadPoolExecutor(
        max_workers=3
    ) as executor:

        results = list(
            executor.map(
                inspect_image,
                selected
            )
        )

    for result in results:

        print(
            result["event_key"],
            "| HOST:", result["domain"],
            "| HTTP:", result["status"],
            "| TYPE:", result["content_type"],
            "| DECODED:", result["decoded"],
            "| SIZE:", result["size"],
            "| ERROR:", result["error"]
        )

    print("\n===== CHAT IMAGE URL CHECK =====")

    images = ImageRepository().get_images(
        list(TEST_KEYS[:2])
    )

    for key, url in images.items():

        print(
            key,
            "| URL:", url
        )

    print("\n===== DIAGNOSTIC SUMMARY =====")

    print("CHECKED:", len(results))

    print(
        "DECODED:",
        sum(
            result["decoded"]
            for result in results
        )
    )

    print(
        "ERROR_TYPES:",
        dict(Counter(
            result["error"]
            for result in results
            if result["error"]
        ))
    )

    print(
        "[SUCCESS] Image delivery diagnostic completed"
    )


if __name__ == "__main__":
    main()
