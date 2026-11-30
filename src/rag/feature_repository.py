from trino_retriever import TrinoRetriever


class FeatureRepository:

    def __init__(self, retriever=None):

        self.retriever = (
            retriever
            if retriever is not None
            else TrinoRetriever()
        )

    def execute(self, sql, parameters=None):

        connection = self.retriever.connect()
        cursor = None

        try:

            cursor = connection.cursor()

            cursor.execute(
                sql,
                parameters or []
            )

            columns = [
                item[0]
                for item in cursor.description
            ]

            return [
                dict(zip(columns, row))
                for row in cursor.fetchall()
            ]

        finally:

            try:

                if cursor is not None:
                    cursor.close()

            finally:

                connection.close()

    @staticmethod
    def validate_user_id(user_id):

        if user_id is None:
            return

        if (
            type(user_id) is not int
            or not 1 <= user_id <= 2**64 - 1
        ):
            raise ValueError("INVALID_USER_ID")

    def get_user(self, user_id):

        self.validate_user_id(user_id)

        if user_id is None:
            return None

        rows = self.execute(
            """
            SELECT
                user_id,
                preferred_district,
                is_active
            FROM cultureflow.silver.app_users
            WHERE user_id = CAST(? AS DECIMAL(20,0))
              AND is_deleted = FALSE
              AND is_active = TRUE
            """,
            [str(user_id)]
        )

        if len(rows) > 1:
            raise RuntimeError(
                "DUPLICATE_USER"
            )

        return rows[0] if rows else None

    def get_preferences(self, user_id):

        self.validate_user_id(user_id)

        if user_id is None:
            return {}

        rows = self.execute(
            """
            SELECT
                preference_type,
                preference_value,
                view_count,
                click_count,
                current_favorite_count
            FROM cultureflow.gold.user_preferences
            WHERE user_id = CAST(? AS DECIMAL(20,0))
            """,
            [str(user_id)]
        )

        result = {}

        for row in rows:

            key = (
                row["preference_type"],
                row["preference_value"]
            )

            if key in result:
                raise RuntimeError(
                    "DUPLICATE_PREFERENCE"
                )

            result[key] = row

        return result

    def get_engagement(self, event_keys):

        keys = sorted(set(event_keys))

        if not keys:
            return {}

        if len(keys) > 1000:
            raise ValueError(
                "FEATURE_LIMIT_EXCEEDED"
            )

        placeholders = ", ".join(
            "?" for _ in keys
        )

        rows = self.execute(
            f"""
            SELECT
                event_key,
                view_count,
                click_count,
                current_favorite_count,
                unique_engaged_users
            FROM cultureflow.gold.event_engagement
            WHERE event_key IN ({placeholders})
            """,
            keys
        )

        result = {}

        for row in rows:

            key = row["event_key"]

            if key in result:
                raise RuntimeError(
                    "DUPLICATE_ENGAGEMENT"
                )

            result[key] = row

        return result
