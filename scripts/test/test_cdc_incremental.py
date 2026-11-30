import json
from uuid import uuid4

from test_mysql_cdc import (
    execute_mysql,
    validate_charset,
    validate_connector
)

from test_app_cdc import (
    get_event_keys,
    wait_for_events
)


def main():

    validate_charset()
    validate_connector()

    event_key = get_event_keys()[0]

    test_name = "INCREMENTAL_TEST_" + uuid4().hex[:12]

    result = execute_mysql(f"""

        START TRANSACTION;

        INSERT INTO users (
            user_name,
            preferred_district
        )
        VALUES (
            '{test_name}',
            '종로구'
        );

        SET @uid = LAST_INSERT_ID();

        INSERT INTO favorites (
            user_id,
            event_key
        )
        VALUES (
            @uid,
            '{event_key}'
        );

        SET @fid = LAST_INSERT_ID();

        INSERT INTO user_events (
            user_id,
            event_key,
            action_type
        )
        VALUES (
            @uid,
            '{event_key}',
            'CLICK'
        );

        SET @aid = LAST_INSERT_ID();

        COMMIT;

        SELECT @uid, @fid, @aid;

    """)

    user_id, favorite_id, activity_id = [
        int(value)
        for value in result.split("\t")
    ]

    print("TEST_USER:", test_name)
    print("EVENT_KEY:", event_key)
    print("USER_ID:", user_id)
    print("FAVORITE_ID:", favorite_id)
    print("ACTIVITY_ID:", activity_id)

    tests = [
        ("users", "user_id", user_id),
        ("favorites", "favorite_id", favorite_id),
        ("user_events", "activity_id", activity_id)
    ]

    for table, pk_name, pk_value in tests:

        wait_for_events(
            table,
            pk_name,
            pk_value,
            ["c"]
        )

        print(f"[PASS] New CDC event: {table}")

    print("NEW_CDC_MESSAGES: 3")

    print("[SUCCESS] Incremental CDC generation")


if __name__ == "__main__":
    main()
