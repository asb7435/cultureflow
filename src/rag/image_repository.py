from urllib.parse import urlsplit

from feature_repository import FeatureRepository


class ImageRepository:

    def __init__(self, repository=None):

        self.repository = (
            repository or FeatureRepository()
        )

    @staticmethod
    def safe_image_url(value):

        if not isinstance(value, str):
            return None

        value = value.strip()

        try:

            parsed = urlsplit(value)

            if (
                parsed.scheme in {"http", "https"}
                and parsed.hostname
                and not parsed.username
                and not parsed.password
                and not any(
                    char.isspace()
                    for char in value
                )
                and len(value) <= 2048
            ):

                return value

        except ValueError:

            pass

        return None

    def get_images(self, event_keys):

        keys = sorted(set(event_keys))

        if not keys:
            return {}

        if len(keys) > 1000:
            raise ValueError("IMAGE_QUERY_LIMIT")

        placeholders = ", ".join(
            "?" for _ in keys
        )

        rows = self.repository.execute(
            f"""
            SELECT event_key, image_url
            FROM cultureflow.gold.event_recommendation
            WHERE event_key IN ({placeholders})
            """,
            keys
        )

        return {
            row["event_key"]:
                self.safe_image_url(
                    row["image_url"]
                )
            for row in rows
        }

    def featured_events(self, limit=6):

        if (
            type(limit) is not int
            or not 1 <= limit <= 12
        ):
            raise ValueError("INVALID_LIMIT")

        rows = self.repository.execute(
            f"""
            SELECT
                event_key,
                title,
                district,
                category,
                venue,
                start_date,
                end_date,
                price_type,
                min_price,
                max_price,
                fee_text,
                is_price_searchable,
                official_url,
                source_url,
                image_url,
                as_of_date
            FROM cultureflow.gold.event_recommendation
            WHERE end_date >= CAST(
                current_timestamp
                AT TIME ZONE 'Asia/Seoul'
                AS DATE
            )
              AND image_url IS NOT NULL
              AND TRIM(image_url) <> ''
            ORDER BY
                CASE
                    WHEN price_type = 'FREE' THEN 0
                    ELSE 1
                END,
                start_date DESC,
                event_key
            LIMIT {limit}
            """
        )

        for row in rows:

            row["image_url"] = (
                self.safe_image_url(
                    row["image_url"]
                )
            )

        return rows
