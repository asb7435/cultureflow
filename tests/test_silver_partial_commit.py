import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

import silver_cdc_current_state as etl


FAILURE_MARKER = (
    "TEST_FAILURE_AFTER_USERS_COMMIT"
)


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowSilverPartialCommit")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    history = None

    try:

        print("SPARK_VERSION:", spark.version)

        history = spark.table(
            etl.HISTORY_TABLE
        ).persist()

        assert history.count() == 22

        print("HISTORY_ROWS:", history.count())

        # Users 테이블만 먼저 Commit
        counts = etl.process_table(
            spark,
            history,
            "users"
        )

        assert counts == (4, 2, 2)

        users = spark.table(
            "cultureflow.silver.app_users"
        )

        assert users.filter(
            (F.col("user_id") == 4)
            & (
                F.col("preferred_district")
                == "용산구"
            )
            & (~F.col("is_deleted"))
        ).count() == 1

        # Favorites와 User Events는 아직 미반영
        favorites = spark.table(
            "cultureflow.silver.app_favorites"
        )

        assert favorites.filter(
            (F.col("favorite_id") == 2)
            & (~F.col("is_deleted"))
        ).count() == 1

        events = spark.table(
            "cultureflow.silver.app_user_events"
        )

        assert events.count() == 3

        print("[PASS] Users commit completed")

        print(
            "[PASS] Remaining tables not committed"
        )

        print(
            "[INJECT] Failure after Users commit"
        )

        raise RuntimeError(FAILURE_MARKER)

    finally:

        if history is not None:

            history.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
