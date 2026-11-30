import re

from pathlib import Path
from pyspark.sql import SparkSession


TABLE_NAME = "cultureflow.gold.event_recommendation"

DDL_PATH = Path(
    "/opt/cultureflow/sql/ddl/gold/"
    "001_create_event_recommendation.sql"
)


def parse_ddl_columns(ddl):

    columns = []

    pattern = re.compile(
        r"^\s*([a-z_][a-z0-9_]*)\s+"
        r"(ARRAY<STRING>|STRING|DATE|INT|"
        r"BIGINT|DOUBLE|BOOLEAN|TIMESTAMP)"
        r"(\s+NOT NULL)?"
        r"(?:\s+COMMENT\s+'[^']*')?"
        r"\s*,?\s*$",
        re.IGNORECASE
    )

    type_mapping = {
        "STRING": "string",
        "DATE": "date",
        "INT": "int",
        "BIGINT": "bigint",
        "DOUBLE": "double",
        "BOOLEAN": "boolean",
        "TIMESTAMP": "timestamp",
        "ARRAY<STRING>": "array<string>"
    }

    for line in ddl.splitlines():

        match = pattern.fullmatch(line)

        if match is None:
            continue

        name = match.group(1)

        data_type = type_mapping[
            match.group(2).upper()
        ]

        nullable = match.group(3) is None

        columns.append(
            (name, data_type, nullable)
        )

    return columns


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowGoldSchemaTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        ddl = DDL_PATH.read_text(
            encoding="utf-8"
        )

        expected = parse_ddl_columns(ddl)

        actual = [
            (
                field.name,
                field.dataType.simpleString(),
                field.nullable
            )
            for field in spark.table(
                TABLE_NAME
            ).schema.fields
        ]

        print("DDL_COLUMNS:", len(expected))
        print("ICEBERG_COLUMNS:", len(actual))

        assert len(expected) == 38
        assert len(actual) == 38

        mismatches = []

        for position, (left, right) in enumerate(
            zip(expected, actual),
            start=1
        ):

            if left != right:

                mismatches.append({
                    "position": position,
                    "ddl": left,
                    "iceberg": right
                })

                print(
                    "[FAIL]",
                    position,
                    left,
                    right
                )

            else:

                print(
                    "[PASS]",
                    position,
                    left
                )

        assert not mismatches, mismatches

        assert expected[-1] == (
            "gold_run_id",
            "string",
            True
        )

        print("SCHEMA_MISMATCH_COUNT:", len(mismatches))

        print("[SUCCESS] Gold schema consistency")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
