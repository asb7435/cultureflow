import json
import re

from cdc_types import (
    decode_unsigned_decimal,
    decode_epoch_millis,
    normalize_operation
)


SOURCE_DATABASE = "cultureflow_app"

TOPIC_PREFIX = "cultureflow.cultureflow_app."

PRIMARY_KEYS = {
    "users": "user_id",
    "favorites": "favorite_id",
    "user_events": "activity_id"
}

# 실제 인코딩 장애에서 확인된 문자 패턴
MOJIBAKE_PATTERN = re.compile(
    r"[ÃÂìëêí][\u0080-\u00bf\u2000-\u206f]"
)


class CDCParseError(ValueError):

    pass


def require(condition, rule_id, message):

    if not condition:

        raise CDCParseError(
            f"{rule_id}: {message}"
        )


def parse_json_message(raw):

    try:

        message = json.loads(
            bytes(raw).decode("utf-8")
        )

    except (
        TypeError,
        ValueError,
        UnicodeDecodeError
    ) as error:

        raise CDCParseError(
            "CDC001: Invalid JSON message"
        ) from error

    require(
        isinstance(message, dict),
        "CDC001",
        "Message must be an object"
    )

    require(
        isinstance(message.get("payload"), dict),
        "CDC001",
        "Invalid payload object"
    )

    return message


def parse_entity_id(value):

    try:

        result = decode_unsigned_decimal(value)

    except ValueError as error:

        raise CDCParseError(
            "CDC003: Invalid entity ID"
        ) from error

    require(
        result is not None,
        "CDC003",
        "Missing entity ID"
    )

    return result


def validate_key_schema(message, pk_name):

    schema = message.get("schema")

    require(
        isinstance(schema, dict),
        "CDC003",
        "Missing key schema"
    )

    fields = schema.get("fields", [])

    require(
        isinstance(fields, list),
        "CDC003",
        "Invalid key schema fields"
    )

    matched = [
        field for field in fields
        if isinstance(field, dict)
        and field.get("field") == pk_name
    ]

    require(
        len(matched) == 1,
        "CDC003",
        "Primary key schema mismatch"
    )

    field = matched[0]

    parameters = field.get("parameters") or {}

    require(
        field.get("type") == "bytes"
        and field.get("name")
        == "org.apache.kafka.connect.data.Decimal"
        and parameters.get("scale") == "0"
        and parameters.get(
            "connect.decimal.precision"
        ) == "20",
        "CDC003",
        "Unexpected Decimal key schema"
    )


def validate_images(operation, before, after):

    expected = {
        "INSERT": (False, True),
        "UPDATE": (True, True),
        "DELETE": (True, False),
        "SNAPSHOT": (False, True)
    }

    require(
        before is None
        or isinstance(before, dict),
        "CDC005",
        "Invalid before image"
    )

    require(
        after is None
        or isinstance(after, dict),
        "CDC005",
        "Invalid after image"
    )

    actual = (
        before is not None,
        after is not None
    )

    require(
        actual == expected[operation],
        "CDC005",
        "Unexpected before/after structure"
    )


def validate_image_keys(
    before,
    after,
    pk_name,
    entity_id
):

    for image in (before, after):

        if image is None:
            continue

        image_id = parse_entity_id(
            image.get(pk_name)
        )

        require(
            image_id == entity_id,
            "CDC006",
            "Key and image ID mismatch"
        )


def collect_warnings(before, after):

    warnings = set()

    for image in (before, after):

        if image is None:
            continue

        for column, value in image.items():

            if not isinstance(value, str):
                continue

            if (
                "\ufffd" in value
                or MOJIBAKE_PATTERN.search(value)
            ):

                warnings.add(
                    "CDC009_ENCODING_SUSPECTED:"
                    + column
                )

    return sorted(warnings)


def to_json(value):

    if value is None:
        return None

    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":")
    )


def parse_cdc_message(
    topic,
    raw_key,
    raw_value,
    is_tombstone
):

    require(
        isinstance(topic, str)
        and topic.startswith(TOPIC_PREFIX),
        "CDC002",
        "Unknown topic"
    )

    source_table = topic[
        len(TOPIC_PREFIX):
    ]

    require(
        source_table in PRIMARY_KEYS,
        "CDC002",
        "Unknown source table"
    )

    require(
        type(is_tombstone) is bool
        and is_tombstone == (raw_value is None),
        "CDC008",
        "Tombstone flag mismatch"
    )

    pk_name = PRIMARY_KEYS[source_table]

    require(
        raw_key is not None,
        "CDC003",
        "Missing Kafka key"
    )

    key = parse_json_message(raw_key)

    validate_key_schema(key, pk_name)

    entity_id = parse_entity_id(
        key["payload"].get(pk_name)
    )

    result = {
        "source_database": SOURCE_DATABASE,
        "source_table": source_table,
        "entity_id": entity_id,
        "operation": None,
        "is_tombstone": is_tombstone,
        "is_snapshot": None,
        "before_json": None,
        "after_json": None,
        "source_file": None,
        "source_position": None,
        "source_row": None,
        "source_server_id": None,
        "source_event_at": None,
        "connector_processed_at": None,
        "dq_status": "PASS",
        "dq_warnings": []
    }

    if is_tombstone:

        result["operation"] = "TOMBSTONE"

        return result

    value = parse_json_message(raw_value)

    payload = value["payload"]

    try:

        operation = normalize_operation(
            payload.get("op")
        )

    except ValueError as error:

        raise CDCParseError(
            "CDC004: Unknown operation"
        ) from error

    before = payload.get("before")
    after = payload.get("after")

    validate_images(
        operation,
        before,
        after
    )

    validate_image_keys(
        before,
        after,
        pk_name,
        entity_id
    )

    source = payload.get("source")

    require(
        isinstance(source, dict),
        "CDC007",
        "Missing source metadata"
    )

    require(
        source.get("db") == SOURCE_DATABASE
        and source.get("table") == source_table,
        "CDC007",
        "Source metadata mismatch"
    )

    warnings = collect_warnings(
        before,
        after
    )

    result.update({
        "operation": operation,
        "is_snapshot": operation == "SNAPSHOT",
        "before_json": to_json(before),
        "after_json": to_json(after),
        "source_file": source.get("file"),
        "source_position": source.get("pos"),
        "source_row": source.get("row"),
        "source_server_id": source.get("server_id"),
        "source_event_at": decode_epoch_millis(
            source.get("ts_ms")
        ),
        "connector_processed_at": decode_epoch_millis(
            payload.get("ts_ms")
        ),
        "dq_status": (
            "WARNING" if warnings else "PASS"
        ),
        "dq_warnings": warnings
    })

    return result
