from datetime import datetime
from zoneinfo import ZoneInfo

import trino

from search_filters import SearchFilters


COLUMNS = (
    "event_key",
    "title",
    "district",
    "category",
    "venue",
    "start_date",
    "end_date",
    "price_type",
    "min_price",
    "max_price",
    "fee_text",
    "is_price_searchable",
    "event_status",
    "official_url",
    "source_url",
    "search_text",
    "source_hash",
    "as_of_date",
    "gold_run_id"
)

TABLE = "cultureflow.gold.event_recommendation"


class TrinoRetriever:

    def __init__(
        self,
        host=None,
        port=None
    ):

        # Runtime endpoint resolution
        import os

        if host is None:
            host = os.environ.get(
                "CULTUREFLOW_TRINO_HOST",
                "127.0.0.1"
            )

        if port is None:
            port = os.environ.get(
                "CULTUREFLOW_TRINO_PORT",
                "18080"
            )

        if not isinstance(host, str) or not host.strip():
            raise ValueError("INVALID_TRINO_HOST")

        host = host.strip()

        if isinstance(port, bool):
            raise ValueError("INVALID_TRINO_PORT")

        port = int(port)

        if not 1 <= port <= 65535:
            raise ValueError("INVALID_TRINO_PORT")

        self.host = host

        self.port = port

    def connect(self):

        return trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user="cultureflow",
            catalog="cultureflow",
            schema="gold",
            http_scheme="http",
            request_timeout=30
        )

    def build_query(self, filters):

        if not isinstance(
            filters,
            SearchFilters
        ):
            raise TypeError("INVALID_FILTERS")

        today = datetime.now(
            ZoneInfo("Asia/Seoul")
        ).date()

        conditions = [
            "end_date >= ?"
        ]

        parameters = [today]

        if filters.district is not None:

            conditions.append("district = ?")

            parameters.append(
                filters.district
            )

        if filters.category is not None:

            conditions.append("category = ?")

            parameters.append(
                filters.category
            )

        if filters.price_type is not None:

            conditions.append("price_type = ?")

            parameters.append(
                filters.price_type
            )

        if filters.max_budget is not None:

            conditions.append(
                "is_price_searchable = TRUE"
            )

            conditions.append(
                """
                (
                    price_type = 'FREE'
                    OR (
                        price_type = 'PAID'
                        AND max_price IS NOT NULL
                        AND max_price <= ?
                    )
                )
                """
            )

            parameters.append(
                filters.max_budget
            )

        if filters.start_date is not None:

            conditions.append("end_date >= ?")

            parameters.append(
                filters.start_date
            )

        if filters.end_date is not None:

            conditions.append("start_date <= ?")

            parameters.append(
                filters.end_date
            )

        sql = f"""
SELECT
    {", ".join(COLUMNS)}
FROM {TABLE}
WHERE {" AND ".join(conditions)}
ORDER BY start_date, event_key
LIMIT {filters.limit}
"""

        return sql, parameters

    def search(self, filters):

        sql, parameters = self.build_query(
            filters
        )

        connection = self.connect()

        cursor = None

        try:

            cursor = connection.cursor()

            cursor.execute(sql, parameters)

            rows = cursor.fetchall()

            columns = [
                item[0]
                for item in cursor.description
            ]

            assert tuple(columns) == COLUMNS

            results = [
                dict(zip(columns, row))
                for row in rows
            ]

            keys = [
                row["event_key"]
                for row in results
            ]

            assert len(keys) == len(set(keys))

            return results

        finally:

            try:

                if cursor is not None:
                    cursor.close()

            finally:

                connection.close()
