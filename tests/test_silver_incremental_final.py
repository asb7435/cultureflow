import json

from test_mysql_silver_reconciliation import (
    load_mysql,
    load_silver,
    build_index,
    execute_trino
)


def main():

    mysql = build_index(load_mysql())

    silver = build_index(load_silver())

    expected = {
        "users": 2,
        "favorites": 0,
        "user_events": 4
    }

    print("\n===== FINAL RECONCILIATION =====")

    for table, count in expected.items():

        assert len(mysql[table]) == count

        assert len(silver[table]) == count

        assert mysql[table] == silver[table], (
            f"DATA_MISMATCH: {table}"
        )

        print(
            "TABLE:", table,
            "| MYSQL:", len(mysql[table]),
            "| SILVER:", len(silver[table]),
            "| MISMATCH: 0"
        )

    assert (
        silver["users"][4]["preferred_district"]
        == "용산구"
    )

    assert 2 not in silver["favorites"]

    rows = execute_trino("""
        SELECT json_format(
            CAST(
                ARRAY[
                    CAST(COUNT(*) AS VARCHAR),
                    CAST(
                        COUNT_IF(is_tombstone)
                        AS VARCHAR
                    )
                ] AS JSON
            )
        )
        FROM cultureflow.bronze.cdc_events

        UNION ALL

        SELECT json_format(
            CAST(
                ARRAY[
                    CAST(COUNT(*) AS VARCHAR),
                    CAST(
                        COUNT_IF(is_tombstone)
                        AS VARCHAR
                    )
                ] AS JSON
            )
        )
        FROM cultureflow.silver.cdc_change_history
    """)

    assert rows == [
        ["22", "4"],
        ["22", "4"]
    ], rows

    deleted = execute_trino("""
        SELECT json_format(
            CAST(
                ARRAY[
                    CAST(COUNT(*) AS VARCHAR)
                ] AS JSON
            )
        )
        FROM cultureflow.silver.app_favorites
        WHERE favorite_id = 2
          AND is_deleted = true
          AND deleted_at IS NOT NULL
          AND last_operation = 'DELETE'
    """)

    assert deleted == [["1"]]

    print("[PASS] Favorite soft delete")

    print("[PASS] Source and Silver data match")

    print("BRONZE_ROWS: 22")
    print("HISTORY_ROWS: 22")
    print("TOMBSTONES: 4")
    print("ACTIVE_STATE_ROWS: 6")
    print("COLUMN_MISMATCHES: 0")

    print("[SUCCESS] Silver incremental recovery")


if __name__ == "__main__":
    main()
