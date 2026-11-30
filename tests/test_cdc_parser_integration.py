import sys
import json

from collections import Counter

from pyspark.sql import SparkSession

sys.path.insert(
    0,
    "/opt/cultureflow/src/streaming"
)

from cdc_parser import (
    parse_cdc_message,
    CDCParseError
)


TABLE = "cultureflow.bronze.cdc_events"

EXPECTED_OPERATIONS = {
    "INSERT": 9,
    "UPDATE": 3,
    "DELETE": 3,
    "TOMBSTONE": 3
}


def parse_row(row):

    return parse_cdc_message(
        row.topic,
        row.raw_key,
        row.raw_value,
        row.is_tombstone
    )


def expect_error(
    rule,
    topic,
    raw_key,
    raw_value,
    tombstone
):

    try:

        parse_cdc_message(
            topic,
            raw_key,
            raw_value,
            tombstone
        )

    except CDCParseError as error:

        assert str(error).startswith(
            rule + ":"
        ), str(error)

        print(
            "[PASS] Expected error:",
            str(error)
        )

    else:

        raise AssertionError(
            f"Missing validation error: {rule}"
        )


def test_invalid_messages(sample):

    expect_error(
        "CDC001",
        sample.topic,
        sample.raw_key,
        b"INVALID_JSON",
        False
    )

    expect_error(
        "CDC002",
        "unknown.topic",
        sample.raw_key,
        sample.raw_value,
        False
    )

    expect_error(
        "CDC003",
        sample.topic,
        None,
        sample.raw_value,
        False
    )

    value = json.loads(
        bytes(sample.raw_value)
    )

    value["payload"]["op"] = "x"

    expect_error(
        "CDC004",
        sample.topic,
        sample.raw_key,
        json.dumps(value).encode("utf-8"),
        False
    )

    value = json.loads(
        bytes(sample.raw_value)
    )

    value["payload"]["after"] = None

    expect_error(
        "CDC005",
        sample.topic,
        sample.raw_key,
        json.dumps(value).encode("utf-8"),
        False
    )

    value = json.loads(
        bytes(sample.raw_value)
    )

    value["payload"]["after"]["user_id"] = "fA=="

    expect_error(
        "CDC006",
        sample.topic,
        sample.raw_key,
        json.dumps(value).encode("utf-8"),
        False
    )

    value = json.loads(
        bytes(sample.raw_value)
    )

    value["payload"]["source"]["db"] = "wrong_db"

    expect_error(
        "CDC007",
        sample.topic,
        sample.raw_key,
        json.dumps(value).encode("utf-8"),
        False
    )

    expect_error(
        "CDC008",
        sample.topic,
        sample.raw_key,
        sample.raw_value,
        True
    )

    print("[PASS] All eight error rules")


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowCDCParserTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("SPARK_VERSION:", spark.version)

        # 현재 소규모 테스트 데이터만 수집
        rows = (
            spark.table(TABLE)
            .orderBy(
                "topic",
                "kafka_partition",
                "kafka_offset"
            )
            .limit(19)
            .collect()
        )

        assert len(rows) == 18, len(rows)

        operations = Counter()
        quality = Counter()

        parsed_rows = []

        print("\n===== CDC PARSED MESSAGES =====")

        for row in rows:

            parsed = parse_row(row)

            parsed_rows.append(
                (row, parsed)
            )

            operations[
                parsed["operation"]
            ] += 1

            quality[
                parsed["dq_status"]
            ] += 1

            print(
                "TABLE:", parsed["source_table"],
                "| OFFSET:", row.kafka_offset,
                "| ID:", parsed["entity_id"],
                "| OP:", parsed["operation"],
                "| DQ:", parsed["dq_status"]
            )

            if parsed["dq_warnings"]:

                print(
                    "  WARNINGS:",
                    parsed["dq_warnings"]
                )

        assert dict(operations) == (
            EXPECTED_OPERATIONS
        ), operations

        print("[PASS] Operation reconciliation")

        users = [
            parsed
            for _, parsed in parsed_rows
            if parsed["source_table"] == "users"
        ]

        ids = {
            int(row["entity_id"])
            for row in users
        }

        assert ids == {1, 2, 3, 4}

        print("[PASS] Decimal ID conversion")

        corrupted = [
            row for row in users
            if int(row["entity_id"]) == 1
            and row["operation"] in {
                "INSERT", "UPDATE", "DELETE"
            }
        ]

        assert len(corrupted) == 3

        assert all(
            row["dq_status"] == "WARNING"
            for row in corrupted
        )

        print("[PASS] Known encoding anomaly detection")

        valid_users = [
            row for row in users
            if int(row["entity_id"]) in {2, 3, 4}
        ]

        assert all(
            row["dq_status"] == "PASS"
            for row in valid_users
        )

        print("[PASS] Valid Korean text preserved")

        sample = next(
            row
            for row, parsed in parsed_rows
            if parsed["source_table"] == "users"
            and parsed["operation"] == "INSERT"
            and int(parsed["entity_id"]) == 4
        )

        print("\n===== NEGATIVE TESTS =====")

        test_invalid_messages(sample)

        print("\n===== CDC PARSER SUMMARY =====")

        print("INPUT_ROWS:", len(rows))

        print("PARSED_ROWS:", len(parsed_rows))

        for operation, count in sorted(
            operations.items()
        ):

            print(operation + "_COUNT:", count)

        print("DQ_PASS:", quality["PASS"])

        print("DQ_WARNING:", quality["WARNING"])

        print("ERROR_RULES_TESTED: 8")

        print("[SUCCESS] CDC parser integration test")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
