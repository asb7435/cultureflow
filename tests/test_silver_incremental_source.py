from test_mysql_silver_reconciliation import (
    execute_mysql,
    load_mysql,
    build_index
)


def main():

    baseline = build_index(load_mysql())

    assert len(baseline["users"]) == 2
    assert len(baseline["favorites"]) == 1
    assert len(baseline["user_events"]) == 3

    user = baseline["users"][4]
    favorite = baseline["favorites"][2]

    assert user["preferred_district"] == "종로구"
    assert favorite["user_id"] == 4

    event_key = favorite["event_key"]

    assert event_key.startswith("SEOUL_")
    assert event_key[6:].isdigit()

    sql = f"""
        START TRANSACTION;

        UPDATE users
        SET preferred_district = '용산구'
        WHERE user_id = 4
          AND preferred_district = '종로구';

        SELECT JSON_ARRAY('UPDATE', ROW_COUNT());

        DELETE FROM favorites
        WHERE favorite_id = 2
          AND user_id = 4;

        SELECT JSON_ARRAY('DELETE', ROW_COUNT());

        INSERT INTO user_events (
            user_id,
            event_key,
            action_type
        )
        VALUES (
            4,
            '{event_key}',
            'VIEW'
        );

        SELECT JSON_ARRAY('INSERT', ROW_COUNT());

        COMMIT;
    """

    results = execute_mysql(sql)

    assert results == [
        ["UPDATE", 1],
        ["DELETE", 1],
        ["INSERT", 1]
    ], results

    current = build_index(load_mysql())

    assert (
        current["users"][4]["preferred_district"]
        == "용산구"
    )

    assert 2 not in current["favorites"]

    assert len(current["user_events"]) == 4

    new_ids = (
        set(current["user_events"])
        - set(baseline["user_events"])
    )

    assert len(new_ids) == 1

    activity_id = next(iter(new_ids))

    activity = current["user_events"][activity_id]

    assert activity["user_id"] == 4
    assert activity["action_type"] == "VIEW"
    assert activity["event_key"] == event_key

    print("UPDATED_USER_ID: 4")
    print("DELETED_FAVORITE_ID: 2")
    print("NEW_ACTIVITY_ID:", activity_id)
    print("SOURCE_CHANGES: 3")
    print("EXPECTED_CDC_MESSAGES: 4")
    print("[SUCCESS] MySQL incremental changes")


if __name__ == "__main__":
    main()
