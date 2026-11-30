import csv
import json
import re
import subprocess
import time

from uuid import uuid4

from test_mysql_cdc import (
    execute_mysql,
    validate_charset,
    validate_connector,
    decode_unsigned_bigint
)


PREFIX = "cultureflow.cultureflow_app."

TEST_NAME = "APP_CDC_TEST_" + uuid4().hex[:12]


# ==========================================
# 1. Gold 실제 문화행사 조회
# ==========================================

def get_event_keys():

    result = subprocess.run(
        [
            "docker",
            "exec",
            "cultureflow-trino",
            "trino",
            "--output-format",
            "CSV",
            "--execute",
            """
            SELECT DISTINCT event_key
            FROM cultureflow.gold.event_recommendation
            ORDER BY event_key
            LIMIT 2
            """
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True
    )

    keys = [
        row[0]
        for row in csv.reader(
            result.stdout.splitlines()
        )
        if row
    ]

    assert len(keys) == 2
    assert len(set(keys)) == 2

    for key in keys:

        assert re.fullmatch(
            r"SEOUL_[0-9]+", key
        ), key

    print("[PASS] Gold event keys:", keys)

    return keys


# ==========================================
# 2. MySQL 변경 데이터 생성
# ==========================================

def generate_changes(keys):

    event_a, event_b = keys

    result = execute_mysql(f"""

        INSERT INTO users (
            user_name,
            preferred_district
        )
        VALUES (
            '{TEST_NAME}',
            '마포구'
        );

        SET @uid = LAST_INSERT_ID();


        INSERT INTO favorites (
            user_id,
            event_key
        )
        VALUES (
            @uid,
            '{event_a}'
        );

        SET @fid = LAST_INSERT_ID();


        UPDATE favorites
        SET event_key = '{event_b}'
        WHERE favorite_id = @fid;


        DELETE FROM favorites
        WHERE favorite_id = @fid;


        INSERT INTO user_events (
            user_id,
            action_type,
            search_query
        )
        VALUES (
            @uid,
            'SEARCH',
            '서울 무료 전시'
        );

        SET @search_id = LAST_INSERT_ID();


        INSERT INTO user_events (
            user_id,
            event_key,
            action_type
        )
        VALUES (
            @uid,
            '{event_b}',
            'CLICK'
        );

        SET @click_id = LAST_INSERT_ID();


        SELECT
            @uid,
            @fid,
            @search_id,
            @click_id;
    """)

    user_id, favorite_id, search_id, click_id = [
        int(value)
        for value in result.split("\t")
    ]

    ids = {
        "user_id": user_id,
        "favorite_id": favorite_id,
        "search_id": search_id,
        "click_id": click_id
    }

    print("TEST_USER:", TEST_NAME)
    print("TEST_IDS:", ids)

    print("[PASS] MySQL test changes generated")

    return ids


# ==========================================
# 3. Kafka Topic 조회
# ==========================================

def consume_topic(table):

    result = subprocess.run(
        [
            "docker",
            "exec",
            "cultureflow-kafka",
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            PREFIX + table,
            "--partition",
            "0",
            "--offset",
            "earliest",
            "--timeout-ms",
            "5000",
            "--property",
            "print.key=true",
            "--property",
            "print.value=true",
            "--property",
            "key.separator=\t"
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30
    )

    if (
        result.returncode != 0
        and "TimeoutException" not in result.stderr
    ):

        raise RuntimeError(result.stderr)

    events = []

    for line in result.stdout.splitlines():

        if "\t" not in line:
            continue

        raw_key, raw_value = line.split("\t", 1)

        events.append({
            "key": json.loads(raw_key),
            "value": (
                None
                if raw_value == "null"
                else json.loads(raw_value)
            )
        })

    return events


# ==========================================
# 4. Primary Key 기준 이벤트 조회
# ==========================================

def get_events_by_id(events, pk_name, pk_value):

    matched = []

    for event in events:

        if event["key"] is None:
            continue

        key = event["key"]["payload"]

        if pk_name not in key:
            continue

        actual = decode_unsigned_bigint(
            key[pk_name]
        )

        if actual == pk_value:

            matched.append(event)

    return matched


def get_operations(events):

    return [
        (
            "tombstone"
            if event["value"] is None
            else event["value"]["payload"]["op"]
        )
        for event in events
    ]


def wait_for_events(
    table,
    pk_name,
    pk_value,
    expected
):

    for attempt in range(10):

        events = consume_topic(table)

        matched = get_events_by_id(
            events,
            pk_name,
            pk_value
        )

        operations = get_operations(matched)

        if operations == expected:

            return matched

        time.sleep(2)

    raise RuntimeError(
        f"{table} event mismatch: {operations}"
    )


# ==========================================
# 5. users CDC 검증
# ==========================================

def validate_user(ids):

    events = wait_for_events(
        "users",
        "user_id",
        ids["user_id"],
        ["c"]
    )

    row = events[0]["value"]["payload"]["after"]

    assert row["user_name"] == TEST_NAME

    assert row["preferred_district"] == "마포구"

    print("[PASS] users CDC: INSERT")


# ==========================================
# 6. favorites CDC 검증
# ==========================================

def validate_favorites(ids, keys):

    events = wait_for_events(
        "favorites",
        "favorite_id",
        ids["favorite_id"],
        ["c", "u", "d", "tombstone"]
    )

    insert = events[0]["value"]["payload"]
    update = events[1]["value"]["payload"]
    delete = events[2]["value"]["payload"]

    assert insert["before"] is None

    assert insert["after"]["event_key"] == keys[0]

    assert update["before"]["event_key"] == keys[0]

    assert update["after"]["event_key"] == keys[1]

    assert delete["before"]["event_key"] == keys[1]

    assert delete["after"] is None

    for row in [
        insert["after"],
        update["before"],
        update["after"],
        delete["before"]
    ]:

        assert decode_unsigned_bigint(
            row["user_id"]
        ) == ids["user_id"]

    assert events[3]["value"] is None

    assert all(
        event["key"] == events[0]["key"]
        for event in events
    )

    print("[PASS] favorites CDC: INSERT")
    print("[PASS] favorites CDC: UPDATE")
    print("[PASS] favorites CDC: DELETE")
    print("[PASS] favorites CDC: Tombstone")
    print("[PASS] favorites user reference")
    print("[PASS] favorites event reference")


# ==========================================
# 7. user_events CDC 검증
# ==========================================

def validate_activities(ids, keys):

    search_events = wait_for_events(
        "user_events",
        "activity_id",
        ids["search_id"],
        ["c"]
    )

    click_events = wait_for_events(
        "user_events",
        "activity_id",
        ids["click_id"],
        ["c"]
    )

    search = search_events[0][
        "value"
    ]["payload"]["after"]

    click = click_events[0][
        "value"
    ]["payload"]["after"]

    assert search["action_type"] == "SEARCH"

    assert search["event_key"] is None

    assert search["search_query"] == "서울 무료 전시"

    assert click["action_type"] == "CLICK"

    assert click["event_key"] == keys[1]

    for row in [search, click]:

        assert decode_unsigned_bigint(
            row["user_id"]
        ) == ids["user_id"]

    print("[PASS] user_events CDC: SEARCH")
    print("[PASS] user_events CDC: CLICK")
    print("[PASS] user_events user reference")
    print("[PASS] user_events event reference")
    print("[PASS] Korean search query")


# ==========================================
# 8. MySQL 최종 상태 검증
# ==========================================

def validate_mysql_state(ids):

    result = execute_mysql(f"""

        SELECT
            (
                SELECT COUNT(*)
                FROM users
                WHERE user_id = {ids["user_id"]}
            ),
            (
                SELECT COUNT(*)
                FROM favorites
                WHERE favorite_id = {ids["favorite_id"]}
            ),
            (
                SELECT COUNT(*)
                FROM user_events
                WHERE activity_id IN (
                    {ids["search_id"]},
                    {ids["click_id"]}
                )
            );
    """)

    counts = [
        int(value)
        for value in result.split("\t")
    ]

    assert counts == [1, 0, 2], counts

    print("[PASS] MySQL final state:", counts)


# ==========================================
# 9. Main
# ==========================================

def main():

    validate_charset()
    validate_connector()

    keys = get_event_keys()

    ids = generate_changes(keys)

    validate_user(ids)

    validate_favorites(ids, keys)

    validate_activities(ids, keys)

    validate_mysql_state(ids)

    print("\n===== APP CDC TEST SUMMARY =====")

    print("VALIDATED_TABLES: 3")
    print("CDC_INSERT_COUNT: 4")
    print("CDC_UPDATE_COUNT: 1")
    print("CDC_DELETE_COUNT: 1")
    print("TOMBSTONE_COUNT: 1")

    print("RETAINED_TEST_USERS: 1")
    print("RETAINED_TEST_ACTIVITIES: 2")

    print("[SUCCESS] App CDC integration test")


if __name__ == "__main__":

    main()
