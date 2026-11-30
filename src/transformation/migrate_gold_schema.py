from pathlib import Path

from pyspark.sql import SparkSession


TARGET_TABLE = "cultureflow.gold.event_recommendation"

MIGRATION_FILE = Path(
    "/opt/cultureflow/sql/migration/"
    "001_add_gold_run_id.sql"
)


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Gold-Schema-Migration")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        before_df = spark.table(TARGET_TABLE)

        before_count = before_df.count()

        before_columns = before_df.columns

        print("BEFORE_COUNT:", before_count)
        print("BEFORE_COLUMNS:", len(before_columns))

        if "gold_run_id" in before_columns:

            print("[SKIP] gold_run_id already exists")

        else:

            migration_sql = (
                MIGRATION_FILE
                .read_text(encoding="utf-8")
                .strip()
                .rstrip(";")
            )

            spark.sql(migration_sql)

            print("[PASS] Schema evolution completed")

        spark.catalog.refreshTable(TARGET_TABLE)

        after_df = spark.table(TARGET_TABLE)

        after_count = after_df.count()

        field = after_df.schema["gold_run_id"]

        if field.dataType.simpleString() != "string":
            raise RuntimeError("gold_run_id 타입 불일치")

        if before_count != after_count:
            raise RuntimeError("마이그레이션 전후 건수 불일치")

        print("AFTER_COUNT:", after_count)

        print(
            "AFTER_COLUMNS:",
            len(after_df.columns)
        )

        print("GOLD_RUN_ID_TYPE:", field.dataType)

        print("[SUCCESS] Gold schema migration verified")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
