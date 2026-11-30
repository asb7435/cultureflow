from datetime import datetime
from zoneinfo import ZoneInfo

from feature_repository import FeatureRepository

from favorite_repository import (
    FavoriteRepository,
    validate_event_key
)


class FavoriteService:

    def __init__(
        self,
        repository=None,
        features=None
    ):

        self.features = (
            features
            if features is not None
            else FeatureRepository()
        )

        self.repository = (
            repository
            if repository is not None
            else FavoriteRepository(
                features=self.features
            )
        )

    @staticmethod
    def format_price(row):

        if row.get("is_free") is True:
            return "무료"

        minimum = row.get("min_price")

        maximum = row.get("max_price")

        if row.get("price_parse_status") == "SUCCESS":

            if minimum is not None and maximum is not None:

                if minimum == maximum:

                    return f"{int(minimum):,}원"

                return (
                    f"{int(minimum):,}"
                    f"~{int(maximum):,}원"
                )

        return (
            row.get("fee_text")
            or "요금 확인 필요"
        )

    @staticmethod
    def date_text(value):

        if value is None:
            return None

        if hasattr(value, "isoformat"):

            return value.isoformat()

        return str(value)

    def build_source(self, row):

        today = datetime.now(
            ZoneInfo("Asia/Seoul")
        ).date().isoformat()

        start = self.date_text(
            row.get("start_date")
        )

        end = self.date_text(
            row.get("end_date")
        )

        if end and end < today:

            event_status = "ENDED"

        elif start and start > today:

            event_status = "UPCOMING"

        else:

            event_status = "ONGOING"

        if row.get("is_free") is True:

            price_type = "FREE"

        elif (
            row.get("price_parse_status")
            == "SUCCESS"
        ):

            price_type = "PAID"

        else:

            price_type = "CHECK_REQUIRED"

        return {
            "event_key": row["event_key"],
            "citation_id": "S1",

            "title": (
                row.get("title")
                or "행사 정보 확인 필요"
            ),

            "district": row.get("district"),
            "category": row.get("category"),
            "venue": row.get("venue"),

            "start_date": start,
            "end_date": end,

            "price": self.format_price(row),
            "price_type": price_type,

            "source_url": (
                row.get("official_url")
                or row.get("source_url")
            ),

            "official_url": row.get("official_url"),
            "image_url": row.get("image_url"),

            "event_status": event_status,

            "as_of_date": today,
            "gold_run_id": None,

            "semantic_score": None,
            "recommendation_score": None,
            "recommendation_reasons": []
        }

    @staticmethod
    def missing_source(event_key):

        return {
            "event_key": event_key,
            "citation_id": "S1",

            "title": "행사 정보 확인 필요",
            "district": None,
            "category": None,
            "venue": None,

            "start_date": None,
            "end_date": None,

            "price": "정보 없음",
            "price_type": "CHECK_REQUIRED",

            "source_url": None,
            "official_url": None,
            "image_url": None,

            "event_status": "UNAVAILABLE",

            "semantic_score": None,
            "recommendation_score": None,
            "recommendation_reasons": []
        }

    def load_saved_events(self, user_id):

        favorites = (
            self.repository.list_favorites(
                user_id,
                limit=500
            )
        )

        if not favorites:

            return {}

        keys = [
            validate_event_key(
                favorite["event_key"]
            )

            for favorite in favorites
        ]

        placeholders = ", ".join(
            "?" for _ in keys
        )

        rows = self.features.execute(
            f"""
            SELECT
                event_key,
                title,
                district,
                category,
                venue,
                start_date,
                end_date,
                is_free,
                min_price,
                max_price,
                fee_text,
                price_parse_status,
                official_url,
                source_url,
                image_url
            FROM cultureflow.silver.events
            WHERE event_key IN ({placeholders})
            """,
            keys
        )

        by_key = {}

        for row in rows:

            key = row["event_key"]

            if key in by_key:

                raise RuntimeError(
                    "DUPLICATE_EVENT_MASTER"
                )

            by_key[key] = row

        saved = {}

        for key in keys:

            if key in by_key:

                saved[key] = self.build_source(
                    by_key[key]
                )

            else:

                saved[key] = (
                    self.missing_source(key)
                )

        return saved

    def set_favorite(
        self,
        user_id,
        event_key,
        desired_state
    ):

        if type(desired_state) is not bool:

            raise ValueError(
                "INVALID_FAVORITE_STATE"
            )

        if desired_state:

            return self.repository.add_favorite(
                user_id,
                event_key
            )

        return self.repository.remove_favorite(
            user_id,
            event_key
        )
