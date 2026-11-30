import re

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T


DDL_DIR = Path(
    "/opt/cultureflow/sql/ddl/gold"
)

TABLES = [
    (
        "003_create_event_engagement.sql",
        "event_engagement"
    ),
    (
        "004_create_user_preferences.sql",
        "user_preferences"
    ),
    (
        "005_create_daily_user_activity.sql",
        "daily_user_activity"
    )
]

EXPECTED_PROPERTIES = {
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": "134217728",
    "write.merge.mode": "copy-on-write"
}


# ==========================================
# 1. DDL에서 기대 스키마 추출
# ==========================================

def parse_ddl_schema(ddl):

    match = re.search(
        r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS"
        r"\s+\S+\s*\((.*?)\)\s*USING",
        ddl,
        flags=re.IGNORECASE | re.DOTALL
    )

    if match is None:

        raise ValueError(
            "DDL_SCHEMA_NOT_FOUND"
        )

    body = match.group(1)

    schema = []

    for line in body.splitlines():

        line = line.strip().rstrip(",")

        if not line:
            continue

        parts = re.fullmatch(
            r"(\w+)\s+"
            r"([A-Za-z_]+(?:\(\d+,\s*\d+\))?)"
            r"(?:\s+(NOT NULL))?",
            line,
            flags=re.IGNORECASE
        )

        if parts is None:

            raise ValueError(
                "UNSUPPORTED_DDL_COLUMN: " + line
            )

        name, data_type, not_null = parts.groups()

        data_type = (
            data_type.lower()
            .replace(" ", "")
        )

        schema.append(
            (
                name,
                data_type,
                not bool(not_null)
            )
        )

    assert schema

    assert len({
        field[0] for field in schema
    }) == len(schema)

    return schema


# ==========================================
# 2. Iceberg 테이블 검증
# ==========================================

def validate_table(
    spark,
    table_name,
    expected_schema
):

    spark.catalog.refreshTable(
        table_name
    )

    df = spark.table(table_name)

    actual_schema = [
        (
            field.name,
            field.dataType.simpleString(),
            field.nullable
        )
        for field in df.schema.fields
    ]

    assert actual_schema == expected_schema, {
        "table": table_name,
        "expected": expected_schema,
        "actual": actual_schema
    }

    properties = {
        row["key"]: row["value"]
        for row in spark.sql(
            f"SHOW TBLPROPERTIES {table_name}"
        ).collect()
    }

    for key, expected in (
        EXPECTED_PROPERTIES.items()
    ):

        actual = properties.get(key)

        assert actual == expected, {
            "table": table_name,
            "property": key,
            "expected": expected,
            "actual": actual
        }

    rows = df.count()

    print("TABLE:", table_name)
    print("COLUMN_COUNT:", len(actual_schema))
    print("ROW_COUNT:", rows)

    print("[PASS] Column names and order")
    print("[PASS] Data types")
    print("[PASS] Nullable constraints")
    print("[PASS] Iceberg properties")

    return len(actual_schema), rows


# ==========================================
# 3. Main
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowCreateGoldCDC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("SPARK_VERSION:", spark.version)

        spark.sql("""
            CREATE NAMESPACE IF NOT EXISTS
            cultureflow.gold
        """)

        print("[PASS] Gold namespace")

        summary = {}

        for filename, name in TABLES:

            ddl = (
                DDL_DIR / filename
            ).read_text(
                encoding="utf-8"
            )

            expected_schema = (
                parse_ddl_schema(ddl)
            )

            table_name = (
                "cultureflow.gold." + name
            )

            existed = (
                spark.catalog.tableExists(
                    table_name
                )
            )

            spark.sql(ddl)

            print(
                f"\n===== {name.upper()} ====="
            )

            print(
                "TABLE_ACTION:",
                "REUSED" if existed else "CREATED"
            )

            summary[name] = validate_table(
                spark,
                table_name,
                expected_schema
            )

        print("\n===== GOLD CDC DDL SUMMARY =====")

        for name, (columns, rows) in (
            summary.items()
        ):

            print(
                f"{name}: "
                f"columns={columns}, "
                f"rows={rows}"
            )

        print("TABLE_COUNT:", len(summary))

        print(
            "VALIDATED_COLUMNS:",
            sum(
                columns
                for columns, _ in summary.values()
            )
        )

        print("SCHEMA_MISMATCH_COUNT: 0")

        print("[SUCCESS] Gold CDC schema setup")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
