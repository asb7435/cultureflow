from pathlib import Path

from pyspark.sql import SparkSession


TABLE_NAME = "cultureflow.bronze.cdc_events"

DDL_PATH = Path(
    "/opt/cultureflow/sql/ddl/bronze/"
    "001_create_cdc_events.sql"
)

EXPECTED_SCHEMA = [
    ("topic", "string", False),
    ("kafka_partition", "int", False),
    ("kafka_offset", "bigint", False),
    ("kafka_timestamp", "timestamp", True),
    ("kafka_timestamp_type", "int", True),
    ("raw_key", "binary", True),
    ("raw_value", "binary", True),
    ("is_tombstone", "boolean", False),
    ("micro_batch_id", "bigint", False),
    ("ingested_at", "timestamp", False)
]


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowCreateBronzeCDC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        spark.sql("""
            CREATE NAMESPACE IF NOT EXISTS
            cultureflow.bronze
        """)

        print("[PASS] Bronze namespace")

        ddl = DDL_PATH.read_text(
            encoding="utf-8"
        )

        spark.sql(ddl)

        print("[PASS] Bronze CDC table creation")

        actual_schema = [
            (
                field.name,
                field.dataType.simpleString(),
                field.nullable
            )
            for field in spark.table(
                TABLE_NAME
            ).schema.fields
        ]

        print("\n===== BRONZE CDC SCHEMA =====")

        assert len(actual_schema) == len(
            EXPECTED_SCHEMA
        ), actual_schema

        for expected, actual in zip(
            EXPECTED_SCHEMA,
            actual_schema
        ):

            assert expected == actual, {
                "expected": expected,
                "actual": actual
            }

            print(
                actual[0],
                actual[1],
                "NULLABLE" if actual[2]
                else "NOT NULL",
                "PASS"
            )

        properties = {
            row["key"]: row["value"]
            for row in spark.sql(
                f"SHOW TBLPROPERTIES {TABLE_NAME}"
            ).collect()
        }

        assert properties.get(
            "write.format.default"
        ) == "parquet"

        assert properties.get(
            "write.parquet.compression-codec"
        ) == "zstd"

        assert properties.get(
            "write.merge.mode"
        ) == "copy-on-write"

        print("[PASS] Iceberg table properties")

        row_count = spark.table(
            TABLE_NAME
        ).count()

        print("\n===== BRONZE CDC SUMMARY =====")
        print("TABLE:", TABLE_NAME)
        print("COLUMN_COUNT:", len(actual_schema))
        print("ROW_COUNT:", row_count)

        print("[PASS] Schema consistency")
        print("[SUCCESS] Bronze CDC schema setup")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
