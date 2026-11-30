import base64
import json
import subprocess
import time

from uuid import uuid4

import requests


MYSQL_CONTAINER = "cultureflow-mysql"

KAFKA_CONTAINER = "cultureflow-kafka"

TOPIC = "cultureflow.cultureflow_app.users"

CONNECTOR_NAME = "cultureflow-mysql-cdc"

CONNECT_URL = "http://localhost:18083"

TEST_NAME = "CDC_TEST_" + uuid4().hex[:12]


# ==========================================
# 1. MySQL 실행
# ==========================================

def execute_mysql(sql):

    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            MYSQL_CONTAINER,
            "sh",
            "-c",
            (
                'MYSQL_PWD="$MYSQL_PASSWORD" '
                'exec mysql '
                '--default-character-set=utf8mb4 '
                '-ucultureflow_app '
                '-N -B cultureflow_app'
            )
        ],
        input=sql,
        text=True,
        encoding="utf-8",
        capture_output=True,
        check=True
    )

    return result.stdout.strip()


# ==========================================
# 2. MySQL Character Set 검증
# ==========================================

def validate_charset():

    result = execute_mysql("""
        SELECT
            @@character_set_client,
            @@character_set_connection,
            @@character_set_results;
    """)

    charsets = result.split("\t")

    print("MYSQL_CHARSETS:", charsets)

    assert charsets == [
        "utf8mb4",
        "utf8mb4",
        "utf8mb4"
    ], charsets

    print("[PASS] MySQL UTF-8 client configuration")


# ==========================================
# 3. Kafka 메시지 조회
# ==========================================

def consume_messages():

    result = subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            TOPIC,
            "--from-beginning",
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

    if result.returncode != 0:

        if "TimeoutException" not in result.stderr:

            raise RuntimeError(
                result.stderr
            )

    events = []

    for line in result.stdout.splitlines():

        if "\t" not in line:

            continue

        raw_key, raw_value = line.split("\t", 1)

        key = json.loads(raw_key)

        value = (
            None
            if raw_value == "null"
            else json.loads(raw_value)
        )

        events.append({
            "key": key,
            "value": value
        })

    return events


# ==========================================
# 4. 테스트 사용자 이벤트 추출
# ==========================================

def get_test_events(events):

    matched = []

    for event in events:

        value = event["value"]

        if value is None:

            continue

        payload = value.get("payload") or {}

        before = payload.get("before") or {}
        after = payload.get("after") or {}

        if (
            before.get("user_name") == TEST_NAME
            or after.get("user_name") == TEST_NAME
        ):

            matched.append(event)

    return matched


# ==========================================
# 5. BIGINT UNSIGNED 디코딩
# ==========================================

def decode_unsigned_bigint(value):

    if isinstance(value, int):

        return value

    if isinstance(value, str):

        raw = base64.b64decode(
            value,
            validate=True
        )

        decoded = int.from_bytes(
            raw,
            byteorder="big",
            signed=True
        )

        if decoded < 0:

            raise ValueError(
                "Negative unsigned bigint"
            )

        return decoded

    raise TypeError(
        f"Unsupported ID type: {type(value)}"
    )


# ==========================================
# 6. CDC 상태 확인
# ==========================================

def validate_connector():

    response = requests.get(
        f"{CONNECT_URL}/connectors/"
        f"{CONNECTOR_NAME}/status",
        timeout=10
    )

    response.raise_for_status()

    status = response.json()

    assert status["connector"]["state"] == "RUNNING"

    assert [
        task["state"]
        for task in status["tasks"]
    ] == ["RUNNING"]

    print("[PASS] Connector readiness")


# ==========================================
# 7. MySQL 데이터 변경
# ==========================================

def generate_changes():

    print("TEST_USER:", TEST_NAME)

    user_id = int(execute_mysql(f"""
        INSERT INTO users (
            user_name,
            preferred_district
        )
        VALUES (
            '{TEST_NAME}',
            '강남구'
        );

        SELECT LAST_INSERT_ID();
    """))

    print("USER_ID:", user_id)

    try:

        actual = execute_mysql(f"""
            SELECT preferred_district
            FROM users
            WHERE user_id = {user_id};
        """)

        assert actual == "강남구", repr(actual)

        print("[PASS] MySQL INSERT value:", actual)

        execute_mysql(f"""
            UPDATE users
            SET preferred_district = '마포구'
            WHERE user_id = {user_id};
        """)

        actual = execute_mysql(f"""
            SELECT preferred_district
            FROM users
            WHERE user_id = {user_id};
        """)

        assert actual == "마포구", repr(actual)

        print("[PASS] MySQL UPDATE value:", actual)

    finally:

        execute_mysql(f"""
            DELETE FROM users
            WHERE user_id = {user_id}
              AND user_name = '{TEST_NAME}';
        """)

    remaining = execute_mysql(f"""
        SELECT COUNT(*)
        FROM users
        WHERE user_id = {user_id};
    """)

    assert remaining == "0"

    print("[PASS] MySQL DELETE")
    print("[PASS] MySQL final state")

    return user_id


# ==========================================
# 8. Kafka CDC 이벤트 검증
# ==========================================

def validate_events(user_id):

    for attempt in range(10):

        events = consume_messages()

        matched = get_test_events(events)

        operations = [
            event["value"]["payload"]["op"]
            for event in matched
        ]

        tombstones = []

        if matched:

            first_key = matched[0]["key"]

            tombstones = [
                event
                for event in events
                if event["value"] is None
                and event["key"] == first_key
            ]

        print(
            f"[CHECK] attempt={attempt + 1}",
            "operations=", operations,
            "tombstones=", len(tombstones)
        )

        if (
            operations == ["c", "u", "d"]
            and len(tombstones) == 1
        ):

            break

        time.sleep(2)

    else:

        raise RuntimeError(
            "CDC event sequence or tombstone mismatch"
        )

    insert = matched[0]["value"]["payload"]

    update = matched[1]["value"]["payload"]

    delete = matched[2]["value"]["payload"]

    assert insert["before"] is None

    assert (
        insert["after"]["preferred_district"]
        == "강남구"
    )

    print("[PASS] INSERT envelope")

    assert (
        update["before"]["preferred_district"]
        == "강남구"
    )

    assert (
        update["after"]["preferred_district"]
        == "마포구"
    )

    print("[PASS] UPDATE envelope")

    assert (
        delete["before"]["preferred_district"]
        == "마포구"
    )

    assert delete["after"] is None

    print("[PASS] DELETE envelope")

    keys = [
        event["key"]
        for event in matched
    ]

    assert keys[0] is not None

    assert keys[0] == keys[1] == keys[2]

    print("[PASS] Stable Kafka message key")

    decoded_key = decode_unsigned_bigint(
        keys[0]["payload"]["user_id"]
    )

    assert decoded_key == user_id

    for row in [
        insert["after"],
        update["before"],
        update["after"],
        delete["before"]
    ]:

        assert decode_unsigned_bigint(
            row["user_id"]
        ) == user_id

        assert row["user_name"] == TEST_NAME

    print("[PASS] BIGINT UNSIGNED decoding:", decoded_key)

    assert len(tombstones) == 1

    print("[PASS] DELETE tombstone")

    print("\n===== CDC EVENT SUMMARY =====")

    for event in matched:

        payload = event["value"]["payload"]

        source = payload["source"]

        before = payload["before"] or {}

        after = payload["after"] or {}

        summary = {
            "op": payload["op"],
            "user_id": decoded_key,
            "before_district": before.get(
                "preferred_district"
            ),
            "after_district": after.get(
                "preferred_district"
            ),
            "binlog_file": source.get("file"),
            "binlog_pos": source.get("pos"),
            "binlog_row": source.get("row")
        }

        print(json.dumps(
            summary,
            ensure_ascii=False
        ))

    print("\n===== CDC TEST SUMMARY =====")
    print("TOPIC:", TOPIC)
    print("INSERT_COUNT: 1")
    print("UPDATE_COUNT: 1")
    print("DELETE_COUNT: 1")
    print("TOMBSTONE_COUNT: 1")
    print("[SUCCESS] MySQL CDC integration test V2")


# ==========================================
# 9. Main
# ==========================================

def main():

    validate_charset()

    validate_connector()

    user_id = generate_changes()

    validate_events(user_id)


if __name__ == "__main__":

    main()
