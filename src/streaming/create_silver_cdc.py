from pathlib import Path

from pyspark.sql import SparkSession


DDL_DIR = Path(
    "/opt/cultureflow/sql/ddl/silver"
)

# 컬럼명, 데이터 타입, Nullable
# False = NOT NULL
# True = NULLABLE

HISTORY_SCHEMA = [
    ("topic", "string", False),
    ("kafka_partition", "int", False),
    ("kafka_offset", "bigint", False),
    ("source_database", "string", False),
    ("source_table", "string", False),
    ("entity_id", "decimal(20,0)", False),
    ("operation", "string", False),
    ("is_tombstone", "boolean", False),
    ("is_snapshot", "boolean", True),
    ("before_json", "string", True),
    ("after_json", "string", True),
    ("source_file", "string", True),
    ("source_position", "bigint", True),
    ("source_row", "int", True),
    ("source_server_id", "bigint", True),
    ("source_event_at", "timestamp", True),
    ("connector_processed_at", "timestamp", True),
    ("kafka_timestamp", "timestamp", True),
    ("dq_status", "string", False),
    ("dq_warnings", "array<string>", True),
    ("bronze_ingested_at", "timestamp", False),
    ("silver_processed_at", "timestamp", False)
]

STATE_COMMON_SCHEMA = [
    ("is_deleted", "boolean", False),
    ("deleted_at", "timestamp", True),
    ("last_operation", "string", False),
    ("last_topic", "string", False),
    ("last_kafka_partition", "int", False),
    ("last_kafka_offset", "bigint", False),
    ("last_source_file", "string", True),
    ("last_source_position", "bigint", True),
    ("last_source_row", "int", True),
    ("last_source_event_at", "timestamp", True),
    ("dq_status", "string", False),
    ("dq_warnings", "array<string>", True),
    ("silver_processed_at", "timestamp", False)
]

USERS_SCHEMA = [
    ("user_id", "decimal(20,0)", False),
    ("user_name", "string", True),
    ("preferred_district", "string", True),
    ("is_active", "boolean", True),
    ("created_at", "timestamp_ntz", True),
    ("updated_at", "timestamp_ntz", True)
] + STATE_COMMON_SCHEMA

FAVORITES_SCHEMA = [
    ("favorite_id", "decimal(20,0)", False),
    ("user_id", "decimal(20,0)", True),
    ("event_key", "string", True),
    ("created_at", "timestamp_ntz", True),
    ("updated_at", "timestamp_ntz", True)
] + STATE_COMMON_SCHEMA

USER_EVENTS_SCHEMA = [
    ("activity_id", "decimal(20,0)", False),
    ("user_id", "decimal(20,0)", True),
    ("event_key", "string", True),
    ("action_type", "string", True),
    ("search_query", "string", True),
    ("occurred_at", "timestamp_ntz", True)
] + STATE_COMMON_SCHEMA

TABLES = [
    (
        "002_create_cdc_change_history.sql",
        "cdc_change_history",
        HISTORY_SCHEMA
    ),
    (
        "003_create_app_users.sql",
        "app_users",
        USERS_SCHEMA
    ),
    (
        "004_create_app_favorites.sql",
        "app_favorites",
        FAVORITES_SCHEMA
    ),
    (
        "005_create_app_user_events.sql",
        "app_user_events",
        USER_EVENTS_SCHEMA
    )
]


EXPECTED_PROPERTIES = {
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": "134217728",
    "write.merge.mode": "copy-on-write"
}


def validate_table(
    spark,
    table_name,
    expected_schema
):

    spark.catalog.refreshTable(table_name)

    df = spark.table(table_name)

    actual_schema = [
        (
            field.name,
            field.dataType.simpleString(),
            field.nullable
        )
        for field in df.schema.fields
    ]

    assert len(actual_schema) == len(
        expected_schema
    ), {
        "table": table_name,
        "expected": len(expected_schema),
        "actual": len(actual_schema)
    }

    for expected, actual in zip(
        expected_schema,
        actual_schema
    ):

        assert expected == actual, {
            "table": table_name,
            "expected": expected,
            "actual": actual
        }

    properties = {
        row["key"]: row["value"]
        for row in spark.sql(
            f"SHOW TBLPROPERTIES {table_name}"
        ).collect()
    }

    for key, expected in EXPECTED_PROPERTIES.items():

        actual = properties.get(key)

        assert actual == expected, {
            "table": table_name,
            "property": key,
            "expected": expected,
            "actual": actual
        }

    count = df.count()

    print("TABLE:", table_name)

    print("COLUMN_COUNT:", len(actual_schema))

    print("ROW_COUNT:", count)

    print("[PASS] Column names and order")

    print("[PASS] Data types")

    print("[PASS] Nullable constraints")

    print("[PASS] Iceberg table properties")

    return count


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowCreateSilverCDCV2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("SPARK_VERSION:", spark.version)

        spark.sql("""
            CREATE NAMESPACE IF NOT EXISTS
            cultureflow.silver
        """)

        print("[PASS] Silver namespace")

        summary = []

        total_columns = 0

        for filename, name, schema in TABLES:

            table_name = (
                f"cultureflow.silver.{name}"
            )

            ddl = (
                DDL_DIR / filename
            ).read_text(
                encoding="utf-8"
            )

            existed = spark.catalog.tableExists(
                table_name
            )

            spark.sql(ddl)

            print(f"\n===== {name.upper()} =====")

            print(
                "TABLE_ACTION:",
                "REUSED" if existed else "CREATED"
            )

            count = validate_table(
                spark,
                table_name,
                schema
            )

            summary.append(
                (name, len(schema), count)
            )

            total_columns += len(schema)

        print("\n===== SILVER CDC DDL SUMMARY =====")

        for name, columns, count in summary:

            print(
                f"{name}: "
                f"columns={columns}, "
                f"rows={count}"
            )

        print("TABLE_COUNT:", len(summary))

        print(
            "VALIDATED_COLUMNS:",
            total_columns
        )

        print(
            "SCHEMA_MISMATCH_COUNT: 0"
        )

        print(
            "[SUCCESS] Silver CDC schema setup V2"
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
