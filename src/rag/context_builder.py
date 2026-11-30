import json

from datetime import date, datetime
from urllib.parse import urlsplit


class ContextBuilder:

    MAX_DOCUMENTS = 5

    @staticmethod
    def normalize(value):

        if isinstance(value, (date, datetime)):
            return value.isoformat()

        return value

    @staticmethod
    def safe_url(value):

        if not isinstance(value, str):
            return None

        try:

            parsed = urlsplit(value.strip())

            if (
                parsed.scheme in {"http", "https"}
                and parsed.hostname
                and not parsed.username
                and not parsed.password
            ):

                return value.strip()

        except ValueError:

            pass

        return None

    @staticmethod
    def format_price(row):

        price_type = row.get("price_type")

        if price_type == "FREE":

            return "무료"

        minimum = row.get("min_price")

        maximum = row.get("max_price")

        if (
            price_type == "PAID"
            and row.get("is_price_searchable")
            and minimum is not None
            and maximum is not None
        ):

            if minimum == maximum:

                return f"{minimum:,}원"

            return (
                f"{minimum:,}원 ~ "
                f"{maximum:,}원"
            )

        return (
            row.get("fee_text")
            or "관람료 확인 필요"
        )

    def build_sources(self, rows):

        sources = []

        seen = set()

        for row in rows[:self.MAX_DOCUMENTS]:

            key = row["event_key"]

            if key in seen:

                raise ValueError(
                    "DUPLICATE_CONTEXT_EVENT"
                )

            seen.add(key)

            source = {

                "citation_id": f"S{len(sources) + 1}",

                "event_key": key,

                "title": row["title"],

                "district": row.get("district"),

                "category": row.get("category"),

                "venue": row.get("venue"),

                "start_date": self.normalize(
                    row.get("start_date")
                ),

                "end_date": self.normalize(
                    row.get("end_date")
                ),

                "price": self.format_price(row),

                "price_type": row.get("price_type"),

                "source_url": (
                    self.safe_url(
                        row.get("official_url")
                    )
                    or self.safe_url(
                        row.get("source_url")
                    )
                ),

                "as_of_date": self.normalize(
                    row.get("as_of_date")
                ),

                "gold_run_id": row.get("gold_run_id"),

                "semantic_score": row.get(
                    "semantic_score"
                ),

                "recommendation_score": row.get(
                    "recommendation_score"
                ),

                "recommendation_reasons": row.get(
                    "recommendation_reasons",
                    []
                )
            }

            sources.append(source)

        return sources

    @staticmethod
    def build_prompt_context(sources):

        records = []

        for source in sources:

            records.append({
                "citation_id":
                    source["citation_id"],
                "title":
                    source["title"][:150],
                "district":
                    source["district"],
                "category":
                    source["category"],
                "price":
                    source["price"][:100]
            })

        return json.dumps(
            records,
            ensure_ascii=False,
            separators=(",", ":")
        )

    @staticmethod
    def render_sources(sources):

        lines = []

        for source in sources:

            lines.append(
                f'[{source["citation_id"]}] '
                f'{source["title"]}'
            )

            lines.append(
                "지역: "
                + (
                    source["district"]
                    or "확인 필요"
                )
            )

            lines.append(
                "장소: "
                + (
                    source["venue"]
                    or "확인 필요"
                )
            )

            lines.append(
                f'기간: {source["start_date"]}'
                f' ~ {source["end_date"]}'
            )

            lines.append(
                f'관람료: {source["price"]}'
            )

            if source["source_url"]:

                lines.append(
                    "출처: "
                    + source["source_url"]
                )

            else:

                lines.append(
                    "출처 링크: 확인 필요"
                )

            lines.append("")

        return "\n".join(lines).strip()
