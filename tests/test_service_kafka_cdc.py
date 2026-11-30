import os
import sys
import json
import time
import base64
import secrets
import subprocess

from pathlib import Path
from uuid import uuid4
from decimal import Decimal


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))
sys.path.insert(0, str(ROOT / "tests"))

from mysql_client import transaction
from secure_auth_service import SecureAuthService
from favorite_repository import FavoriteRepository
from rag_chain import RagChain

from test_activity_repository import read_actions

from test_activity_tracking_ui import (
    click_action
)

from test_favorite_persistence_ui import (
    search,
    click_favorite
)

from test_chat_persistence_ui import (
    create_app,
    login,
    verify,
    logout
)

from test_favorite_service import cleanup


KAFKA_CONTAINER = "cultureflow-kafka"

KAFKA_BOOTSTRAP = "kafka:9092"

KAFKA_BIN = "/opt/kafka/bin"

TOPIC_PREFIX = "cultureflow.cultureflow_app"

TOPICS = {
    "users": f"{TOPIC_PREFIX}.users",

    "favorites":
        f"{TOPIC_PREFIX}.favorites",

    "user_events":
        f"{TOPIC_PREFIX}.user_events"
}

EXPECTED_ACTIONS = [
    "SEARCH",
    "RECOMMEND",
    "VIEW",
    "CLICK",
    "FAVORITE",
    "UNFAVORITE"
]


def kafka_command(
    script,
    arguments,
    timeout=60
):

    return subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            f"{KAFKA_BIN}/{script}",
            *arguments
        ],
        capture_output=True,
        text=True,
        timeout=timeout
    )


def list_topics():

    result = kafka_command(
        "kafka-topics.sh",
        [
            "--bootstrap-server",
            KAFKA_BOOTSTRAP,
            "--list"
        ]
    )

    result.check_returncode()

    return {
        line.strip()
        for line in result.stdout.splitlines()
        if line.strip()
    }


def decode_unsigned(value):

    # Debezium bigint.unsigned.handling.mode=precise
    # Kafka Connect Decimal 값을 정확한 정수로 변환한다.

    if type(value) is int:

        number = value

    elif isinstance(value, str):

        raw = base64.b64decode(
            value,
            validate=True
        )

        number = int.from_bytes(
            raw,
            byteorder="big",
            signed=True
        )

    elif isinstance(value, dict):

        scale = int(
            value.get("scale", 0)
        )

        raw = base64.b64decode(
            value["value"],
            validate=True
        )

        number = Decimal(
            int.from_bytes(
                raw,
                byteorder="big",
                signed=True
            )
        ).scaleb(-scale)

        if number != number.to_integral_value():

            raise ValueError(
                "NON_INTEGER_IDENTIFIER"
            )

        number = int(number)

    else:

        raise TypeError(
            "UNSUPPORTED_IDENTIFIER"
        )

    if not 0 <= number <= 2**64 - 1:

        raise ValueError(
            "UNSIGNED_IDENTIFIER_OUT_OF_RANGE"
        )

    return number


def parse_payload(line):

    line = line.strip()

    if not line or line == "null":

        return None

    try:

        record = json.loads(line)

    except json.JSONDecodeError:

        return None

    if not isinstance(record, dict):

        return None

    payload = record.get(
        "payload",
        record
    )

    if not isinstance(payload, dict):

        return None

    if payload.get("op") not in {
        "c", "u", "d", "r"
    }:

        return None

    return payload


def read_topic(topic, group_id):

    result = kafka_command(
        "kafka-console-consumer.sh",
        [
            "--bootstrap-server",
            KAFKA_BOOTSTRAP,

            "--topic",
            topic,

            "--group",
            group_id,

            "--from-beginning",

            "--timeout-ms",
            "5000",

            "--consumer-property",
            "enable.auto.commit=false"
        ],
        timeout=45
    )

    # Kafka console consumer의 timeout은
    # 읽을 메시지가 더 없을 때 발생할 수 있다.

    if result.returncode != 0:

        stderr = result.stderr

        if "TimeoutException" not in stderr:

            raise RuntimeError(
                f"KAFKA_CONSUMER_FAILED:{topic}"
            )

    payloads = []

    for line in result.stdout.splitlines():

        payload = parse_payload(line)

        if payload is not None:

            payloads.append(payload)

    return payloads


def filter_user_events(payloads, user_id):

    filtered = []

    for payload in payloads:

        image = (
            payload.get("after")
            or payload.get("before")
        )

        if not image:

            continue

        raw_user_id = image.get("user_id")

        if raw_user_id is None:

            continue

        if decode_unsigned(raw_user_id) != user_id:

            continue

        filtered.append(payload)

    return filtered


def read_favorites(user_id):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    favorite_id,
                    user_id,
                    event_key
                FROM favorites
                WHERE user_id = %s
                ORDER BY favorite_id
                """,
                (user_id,)
            )

            return list(cursor.fetchall())


def click_new_chat(app):

    app.button(
        key="new_chat"
    ).click().run()

    verify(app)


def validate_activity_events(
    payloads,
    mysql_rows,
    user_id
):

    inserted = [
        payload["after"]

        for payload in payloads

        if payload["op"] == "c"
        and payload.get("after")
    ]

    assert len(inserted) == len(mysql_rows), {
        "mysql_count": len(mysql_rows),
        "kafka_count": len(inserted)
    }

    kafka_rows = {}

    for row in inserted:

        activity_id = decode_unsigned(
            row["activity_id"]
        )

        assert activity_id not in kafka_rows

        assert decode_unsigned(
            row["user_id"]
        ) == user_id

        kafka_rows[activity_id] = (
            row["action_type"],
            row.get("event_key"),
            row.get("search_query")
        )

    mysql_values = {
        row["activity_id"]: (
            row["action_type"],
            row["event_key"],
            row["search_query"]
        )

        for row in mysql_rows
    }

    assert kafka_rows == mysql_values

    return kafka_rows


def collect_cdc(
    user_id,
    token,
    expected_count
):

    deadline = time.monotonic() + 90

    attempt = 0

    while time.monotonic() < deadline:

        attempt += 1

        collected = {}

        for table, topic in TOPICS.items():

            group = (
                f"cultureflow-service-test-"
                f"{token}-{attempt}-{table}"
            )

            payloads = read_topic(
                topic,
                group
            )

            collected[table] = (
                filter_user_events(
                    payloads,
                    user_id
                )
            )

        activity_count = sum(
            row["op"] == "c"

            for row in
            collected["user_events"]
        )

        favorite_operations = {
            row["op"]

            for row in
            collected["favorites"]
        }

        user_created = any(
            row["op"] == "c"

            for row in
            collected["users"]
        )

        if (
            activity_count >= expected_count
            and {"c", "d"} <= favorite_operations
            and user_created
        ):

            return collected

        time.sleep(2)

    raise AssertionError(
        "CDC_EVENTS_NOT_CAPTURED_WITHIN_TIMEOUT"
    )


def main():

    token = uuid4().hex[:12]

    password = secrets.token_urlsafe(24)

    account = None

    started = time.monotonic()

    previous_tracking = os.environ.get(
        "CULTURELINK_ACTIVITY_TRACKING"
    )

    try:

        # TC01: Kafka 토픽 확인

        actual_topics = list_topics()

        assert set(
            TOPICS.values()
        ) <= actual_topics, {
            "missing_topics": sorted(
                set(TOPICS.values())
                - actual_topics
            )
        }

        print("[PASS] TC01 CDC topics available")

        # TC02: 민감한 인증·채팅 토픽 미생성

        excluded = {
            f"{TOPIC_PREFIX}.auth_accounts",

            f"{TOPIC_PREFIX}.auth_login_attempts",

            f"{TOPIC_PREFIX}.conversations",

            f"{TOPIC_PREFIX}.chat_messages"
        }

        assert not (
            excluded & actual_topics
        )

        print("[PASS] TC02 Private tables excluded")

        # TC03: 실제 RAG 추천 결과 생성

        response = RagChain().answer(
            "서울에서 볼 수 있는 전시 추천해줘",
            user_id=None,
            top_k=1
        )

        assert response["status"] == "SUCCESS"

        assert len(
            response["sources"]
        ) == 1

        source = response["sources"][0]

        event_key = source["event_key"]

        assert source.get("source_url")

        print("[PASS] TC03 Real recommendation")

        print("EVENT_KEY:", event_key)

        # 합성 사용자 생성

        account = SecureAuthService().register(
            f"CDC_SERVICE_{token}",
            f"{token}@example.invalid",
            password
        )

        user_id = account["user_id"]

        print("TEST_USER_ID:", user_id)

        os.environ[
            "CULTURELINK_ACTIVITY_TRACKING"
        ] = "1"

        # TC04: 실제 로그인 및 검색

        app = create_app()

        login(
            app,
            account["email"],
            password
        )

        search(app, response)

        print("[PASS] TC04 Service search")

        # TC05: 행사 상세 보기 및 이동 요청

        click_action(
            app,
            "activity_view_"
        )

        click_action(
            app,
            "activity_click_"
        )

        print("[PASS] TC05 Service interactions")

        # TC06: 실제 즐겨찾기 저장

        click_favorite(
            app,
            event_key
        )

        repository = FavoriteRepository()

        assert repository.is_favorite(
            user_id,
            event_key
        )

        favorites = read_favorites(
            user_id
        )

        assert len(favorites) == 1

        favorite_id = favorites[0][
            "favorite_id"
        ]

        print("[PASS] TC06 Favorite insert")

        # TC07: 실제 즐겨찾기 저장 취소

        click_favorite(
            app,
            event_key
        )

        assert not repository.is_favorite(
            user_id,
            event_key
        )

        assert not read_favorites(
            user_id
        )

        print("[PASS] TC07 Favorite delete")

        # TC08: MySQL 원본 행동 데이터 검증

        mysql_rows = read_actions(
            user_id
        )

        assert len(mysql_rows) == 6

        assert [
            row["action_type"]

            for row in mysql_rows

        ] == EXPECTED_ACTIONS

        assert mysql_rows[0][
            "event_key"
        ] is None

        assert all(
            row["event_key"] == event_key

            for row in mysql_rows[1:]
        )

        assert all(
            row["search_query"] is None

            for row in mysql_rows
        )

        print("[PASS] TC08 MySQL activity baseline")
        print("MYSQL_ACTIVITY_COUNT:", len(mysql_rows))

        # TC09: Kafka CDC 수집 대기 및 확인

        cdc_started = time.monotonic()

        print("===== READ KAFKA CDC EVENTS =====")

        captured = collect_cdc(
            user_id,
            token,
            expected_count=6
        )

        print("[PASS] TC09 Kafka CDC capture")

        print(
            "CDC_OBSERVATION_SECONDS:",
            round(
                time.monotonic()
                - cdc_started,
                3
            )
        )

        # TC10: users INSERT 이벤트 확인

        user_inserts = [
            row["after"]

            for row in captured["users"]

            if row["op"] == "c"
        ]

        assert len(user_inserts) == 1

        user = user_inserts[0]

        assert decode_unsigned(
            user["user_id"]
        ) == user_id

        assert user["user_name"] == (
            account["user_name"]
        )

        print("[PASS] TC10 User CDC insert")

        # TC11: favorites INSERT / DELETE 확인

        favorite_inserts = [
            row["after"]

            for row in captured["favorites"]

            if row["op"] == "c"
        ]

        favorite_deletes = [
            row["before"]

            for row in captured["favorites"]

            if row["op"] == "d"
        ]

        assert len(favorite_inserts) == 1

        assert len(favorite_deletes) == 1

        for row in (
            favorite_inserts
            + favorite_deletes
        ):

            assert decode_unsigned(
                row["favorite_id"]
            ) == favorite_id

            assert row["event_key"] == (
                event_key
            )

            assert decode_unsigned(
                row["user_id"]
            ) == user_id

        print("[PASS] TC11 Favorite CDC insert/delete")

        # TC12: MySQL → Kafka 전수 값 대조

        kafka_rows = (
            validate_activity_events(
                captured["user_events"],
                mysql_rows,
                user_id
            )
        )

        print("[PASS] TC12 Source-to-Kafka reconciliation")

        print(
            "MATCHED_ACTIVITY_IDS:",
            len(kafka_rows)
        )

        # TC13: Debezium Source Metadata 확인

        for table, payloads in captured.items():

            for payload in payloads:

                metadata = payload["source"]

                assert metadata["db"] == (
                    "cultureflow_app"
                )

                assert metadata["table"] == (
                    table
                )

                assert metadata.get("file")

                assert metadata.get("pos") is not None

                assert metadata.get("ts_ms") is not None

        print("[PASS] TC13 CDC source metadata")

        # TC14: 인증정보 및 검색 원문 유출 검사

        forbidden_fields = {
            "password",
            "password_hash",
            "email"
        }

        for payloads in captured.values():

            for payload in payloads:

                for field in (
                    "before",
                    "after"
                ):

                    image = payload.get(field)

                    if not image:

                        continue

                    assert not (
                        forbidden_fields
                        & set(image)
                    )

                    if "search_query" in image:

                        assert image[
                            "search_query"
                        ] is None

        print("[PASS] TC14 CDC data minimization")

        # TC15: 로그아웃 및 화면 변경에 따른
        # 불필요한 행동 데이터 수집 방지

        click_new_chat(app)

        logout(app)

        assert read_actions(
            user_id
        ) == mysql_rows

        print("[PASS] TC15 No unintended activity")

        print("\n===== CDC EVENT RECONCILIATION =====")

        for activity_id, values in sorted(
            kafka_rows.items()
        ):

            action_type, key, _ = values

            print(
                "ACTIVITY_ID:", activity_id,
                "| ACTION:", action_type,
                "| EVENT:", key or "NULL",
                "| MATCH: PASS"
            )

        print("MYSQL_ACTIVITY_COUNT: 6")

        print(
            "KAFKA_ACTIVITY_COUNT:",
            len(kafka_rows)
        )

        print("MISSING_ACTIVITY_COUNT: 0")
        print("DUPLICATE_ACTIVITY_COUNT: 0")
        print("VALUE_MISMATCH_COUNT: 0")

    finally:

        if previous_tracking is None:

            os.environ.pop(
                "CULTURELINK_ACTIVITY_TRACKING",
                None
            )

        else:

            os.environ[
                "CULTURELINK_ACTIVITY_TRACKING"
            ] = previous_tracking

        if account:

            cleanup(account)

            assert not read_actions(
                account["user_id"]
            )

            print("[PASS] Synthetic source data cleanup")

    print("\n===== SERVICE KAFKA CDC SUMMARY =====")

    print("TEST_CASES: 15")
    print("PASSED: 15")
    print("FAILED: 0")

    print("SERVICE_ACTIVITY_CAPTURE: PASS")
    print("USER_CDC: PASS")
    print("FAVORITE_CDC: PASS")
    print("ACTIVITY_CDC: PASS")
    print("SOURCE_RECONCILIATION: PASS")
    print("CDC_METADATA: PASS")
    print("DATA_MINIMIZATION: PASS")

    print(
        "TOTAL_DURATION_SECONDS:",
        round(
            time.monotonic() - started,
            3
        )
    )

    print("[SUCCESS] Service to Kafka CDC")


if __name__ == "__main__":

    main()
