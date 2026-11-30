import csv
import io
import json
import subprocess

from datetime import datetime


TABLE_CONFIG = {
    "users": {
        "silver": "app_users",
        "columns": [
            ("user_id", "id"),
            ("user_name", "string"),
            ("preferred_district", "string"),
            ("is_active", "boolean"),
            ("created_at", "datetime"),
            ("updated_at", "datetime")
        ],
        "expected_active": 2,
        "expected_deleted": 2
    },
    "favorites": {
        "silver": "app_favorites",
        "columns": [
            ("favorite_id", "id"),
            ("user_id", "id"),
            ("event_key", "string"),
            ("created_at", "datetime"),
            ("updated_at", "datetime")
        ],
        "expected_active": 1,
        "expected_deleted": 1
    },
    "user_events": {
        "silver": "app_user_events",
        "columns": [
            ("activity_id", "id"),
            ("user_id", "id"),
            ("event_key", "string"),
            ("action_type", "string"),
            ("search_query", "string"),
            ("occurred_at", "datetime")
        ],
        "expected_active": 3,
        "expected_deleted": 0
    }
}


# ==========================================
# 1. MySQL 및 Trino 조회
# ==========================================

def execute_mysql(sql):

    result = subprocess.run(
        [
            "docker", "exec", "-i",
            "cultureflow-mysql",
            "sh", "-c",
            'MYSQL_PWD="$MYSQL_PASSWORD" '
            'exec mysql '
            '--default-character-set=utf8mb4 '
            '-ucultureflow_app '
            '--batch --raw --skip-column-names '
            'cultureflow_app'
        ],
        input=sql,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
        timeout=120
    )

    return [
        json.loads(line)
        for line in result.stdout.splitlines()
        if line.strip()
    ]


def execute_trino(sql):

    result = subprocess.run(
        [
            "docker", "exec",
            "-e", "TRINO_PAGER=cat",
            "cultureflow-trino",
            "trino",
            "--output-format", "CSV",
            "--execute", sql
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
        timeout=120
    )

    rows = csv.reader(
        io.StringIO(result.stdout)
    )

    return [
        json.loads(row[0])
        for row in rows
        if row
    ]


# ==========================================
# 2. 비교 SQL 생성
# ==========================================

def mysql_expression(column, data_type):

    if data_type == "datetime":

        return (
            f"DATE_FORMAT({column}, "
            "'%Y-%m-%d %H:%i:%s.%f')"
        )

    return (
        f"CAST({column} AS CHAR "
        "CHARACTER SET utf8mb4)"
    )


def trino_expression(column, data_type):

    if data_type == "boolean":

        return (
            f"CASE WHEN {column} IS NULL "
            "THEN CAST(NULL AS VARCHAR) "
            f"WHEN {column} THEN '1' "
            "ELSE '0' END"
        )

    if data_type == "datetime":

        return (
            f"CAST(CAST({column} "
            "AS TIMESTAMP(6)) AS VARCHAR)"
        )

    return f"CAST({column} AS VARCHAR)"


def load_mysql():

    statements = []

    for name, config in TABLE_CONFIG.items():

        expressions = [
            mysql_expression(column, data_type)
            for column, data_type
            in config["columns"]
        ]

        values = ", ".join(
            [f"'{name}'"] + expressions
        )

        statements.append(
            f"SELECT JSON_ARRAY({values}) "
            f"FROM cultureflow_app.{name};"
        )

    sql = (
        "SET SESSION TRANSACTION ISOLATION LEVEL "
        "REPEATABLE READ;\n"
        "START TRANSACTION "
        "WITH CONSISTENT SNAPSHOT, READ ONLY;\n"
        + "\n".join(statements)
        + "\nCOMMIT;"
    )

    return execute_mysql(sql)


def load_silver():

    statements = []

    for name, config in TABLE_CONFIG.items():

        expressions = [
            trino_expression(column, data_type)
            for column, data_type
            in config["columns"]
        ]

        values = ", ".join(
            [f"'{name}'"] + expressions
        )

        statements.append(
            "SELECT json_format("
            f"CAST(ARRAY[{values}] AS JSON)) "
            "FROM cultureflow.silver."
            f"{config['silver']} "
            "WHERE is_deleted = false"
        )

    return execute_trino(
        "\nUNION ALL\n".join(statements)
    )


# ==========================================
# 3. 데이터 표준화
# ==========================================

def normalize_value(value, data_type):

    if value is None:

        return None

    if data_type == "id":

        result = int(value)

        assert 0 <= result <= 18446744073709551615

        return result

    if data_type == "boolean":

        assert value in ("0", "1")

        return value == "1"

    if data_type == "datetime":

        result = datetime.fromisoformat(value)

        assert result.tzinfo is None

        return result.isoformat(
            sep=" ",
            timespec="microseconds"
        )

    if data_type == "string":

        return value

    raise ValueError(data_type)


def build_index(rows):

    result = {
        name: {}
        for name in TABLE_CONFIG
    }

    for row in rows:

        name = row[0]

        columns = TABLE_CONFIG[name]["columns"]

        assert len(row) == len(columns) + 1

        record = {}

        for value, (column, data_type) in zip(
            row[1:],
            columns
        ):

            record[column] = normalize_value(
                value,
                data_type
            )

        pk = columns[0][0]

        key = record[pk]

        assert key is not None

        assert key not in result[name], (
            f"DUPLICATE_PRIMARY_KEY: {name}"
        )

        result[name][key] = record

    return result


# ==========================================
# 4. 양방향 정합성 비교
# ==========================================

def compare_table(name, mysql, silver):

    mysql_keys = set(mysql)

    silver_keys = set(silver)

    missing = mysql_keys - silver_keys

    extra = silver_keys - mysql_keys

    mismatches = []

    compared_values = 0

    timestamp_values = 0

    column_types = dict(
        TABLE_CONFIG[name]["columns"]
    )

    for key in sorted(
        mysql_keys & silver_keys
    ):

        for column in mysql[key]:

            compared_values += 1

            if (
                column_types[column] == "datetime"
                and mysql[key][column] is not None
            ):

                timestamp_values += 1

            if mysql[key][column] != silver[key][column]:

                mismatches.append(
                    (key, column)
                )

    print(f"\n===== {name.upper()} =====")

    print("MYSQL_ROWS:", len(mysql))

    print("SILVER_ACTIVE_ROWS:", len(silver))

    print("MISSING_ROWS:", len(missing))

    print("EXTRA_ROWS:", len(extra))

    print("COLUMN_MISMATCHES:", len(mismatches))

    print("COMPARED_VALUES:", compared_values)

    print("TIMESTAMP_VALUES:", timestamp_values)

    # 이름, 검색어 등 실제 값은 로그에 출력하지 않음
    if missing or extra or mismatches:

        print("MISSING_IDS:", sorted(missing))

        print("EXTRA_IDS:", sorted(extra))

        print("MISMATCH_COLUMNS:", mismatches)

        raise AssertionError(
            f"RECONCILIATION_FAILED: {name}"
        )

    assert len(mysql) == (
        TABLE_CONFIG[name]["expected_active"]
    )

    print("[PASS] MySQL and Silver data match")

    return (
        len(mysql),
        compared_values,
        timestamp_values
    )


# ==========================================
# 5. Soft Delete 검증
# ==========================================

def validate_soft_deletes():

    queries = []

    for name, config in TABLE_CONFIG.items():

        queries.append(f"""
            SELECT json_format(
                CAST(
                    ARRAY[
                        '{name}',
                        CAST(
                            COUNT_IF(is_deleted)
                            AS VARCHAR
                        ),
                        CAST(
                            COUNT_IF(
                                is_deleted
                                AND (
                                    deleted_at IS NULL
                                    OR last_operation <> 'DELETE'
                                )
                            ) AS VARCHAR
                        ),
                        CAST(
                            COUNT_IF(
                                NOT is_deleted
                                AND (
                                    deleted_at IS NOT NULL
                                    OR last_operation = 'DELETE'
                                )
                            ) AS VARCHAR
                        )
                    ] AS JSON
                )
            )
            FROM cultureflow.silver.{config["silver"]}
        """)

    rows = execute_trino(
        "\nUNION ALL\n".join(queries)
    )

    assert len(rows) == len(TABLE_CONFIG)

    total_deleted = 0

    print("\n===== SOFT DELETE VALIDATION =====")

    for name, deleted, invalid, invalid_active in rows:

        deleted = int(deleted)

        invalid = int(invalid)

        invalid_active = int(invalid_active)

        assert deleted == (
            TABLE_CONFIG[name]["expected_deleted"]
        )

        assert invalid == 0

        assert invalid_active == 0

        total_deleted += deleted

        print(
            "TABLE:", name,
            "| DELETED:", deleted,
            "| INVALID_STATE:", invalid + invalid_active
        )

    print("[PASS] Soft delete consistency")

    return total_deleted


# ==========================================
# 6. Main
# ==========================================

def main():

    print("TEST: MySQL to Silver reconciliation")

    mysql = build_index(
        load_mysql()
    )

    silver = build_index(
        load_silver()
    )

    total_rows = 0

    total_values = 0

    total_timestamps = 0

    for name in TABLE_CONFIG:

        rows, values, timestamps = compare_table(
            name,
            mysql[name],
            silver[name]
        )

        total_rows += rows

        total_values += values

        total_timestamps += timestamps

    deleted = validate_soft_deletes()

    assert total_rows == 6

    assert total_values == 35

    assert total_timestamps == 9

    assert deleted == 3

    print("\n===== RECONCILIATION SUMMARY =====")

    print("TABLES_VALIDATED: 3")

    print("MYSQL_ROWS:", total_rows)

    print("SILVER_ACTIVE_ROWS:", total_rows)

    print("SILVER_DELETED_ROWS:", deleted)

    print("COMPARED_COLUMN_VALUES:", total_values)

    print("TIMESTAMP_VALUES:", total_timestamps)

    print("MISSING_ROWS: 0")

    print("EXTRA_ROWS: 0")

    print("COLUMN_MISMATCHES: 0")

    print("[SUCCESS] MySQL Silver reconciliation")


if __name__ == "__main__":

    main()
