import base64
import binascii

from decimal import Decimal
from datetime import datetime, timedelta, timezone


UINT64_MAX = 18446744073709551615

EPOCH_NTZ = datetime(1970, 1, 1)

EPOCH_UTC = datetime(
    1970, 1, 1,
    tzinfo=timezone.utc
)

OPERATION_MAP = {
    "c": "INSERT",
    "u": "UPDATE",
    "d": "DELETE",
    "r": "SNAPSHOT"
}


# ==========================================
# 1. BIGINT UNSIGNED 변환
# ==========================================

def decode_unsigned_decimal(value):

    if value is None:
        return None

    if not isinstance(value, str):

        raise ValueError(
            "INVALID_DECIMAL_TYPE"
        )

    try:

        decoded = base64.b64decode(
            value,
            validate=True
        )

    except (ValueError, binascii.Error) as error:

        raise ValueError(
            "INVALID_DECIMAL_BASE64"
        ) from error

    if not decoded:

        raise ValueError(
            "EMPTY_DECIMAL_BYTES"
        )

    number = int.from_bytes(
        decoded,
        byteorder="big",
        signed=True
    )

    if not 0 <= number <= UINT64_MAX:

        raise ValueError(
            "UNSIGNED_DECIMAL_OUT_OF_RANGE"
        )

    return Decimal(number)


# ==========================================
# 2. MySQL BOOLEAN 변환
# ==========================================

def decode_boolean(value):

    if value is None:
        return None

    if isinstance(value, bool):
        return value

    if type(value) is int:

        if value == 0:
            return False

        if value == 1:
            return True

    raise ValueError(
        "INVALID_BOOLEAN_VALUE"
    )


# ==========================================
# 3. MySQL DATETIME(6)
# ==========================================

def decode_mysql_datetime(value):

    if value is None:
        return None

    if type(value) is not int:

        raise ValueError(
            "INVALID_MICROTIMESTAMP_TYPE"
        )

    return EPOCH_NTZ + timedelta(
        microseconds=value
    )


# ==========================================
# 4. UTC Epoch Milliseconds
# ==========================================

def decode_epoch_millis(value):

    if value is None:
        return None

    if type(value) is not int:

        raise ValueError(
            "INVALID_EPOCH_MILLIS_TYPE"
        )

    return EPOCH_UTC + timedelta(
        milliseconds=value
    )


# ==========================================
# 5. CDC Operation 표준화
# ==========================================

def normalize_operation(
    operation,
    is_tombstone=False
):

    if type(is_tombstone) is not bool:

        raise ValueError(
            "INVALID_TOMBSTONE_FLAG"
        )

    if is_tombstone:

        if operation is not None:

            raise ValueError(
                "TOMBSTONE_OPERATION_CONFLICT"
            )

        return "TOMBSTONE"

    if operation not in OPERATION_MAP:

        raise ValueError(
            "UNKNOWN_CDC_OPERATION"
        )

    return OPERATION_MAP[operation]
