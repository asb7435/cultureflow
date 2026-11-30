import sys
import base64
import unittest

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timedelta, timezone


sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src"
        / "streaming"
    )
)

from cdc_types import (
    UINT64_MAX,
    decode_unsigned_decimal,
    decode_boolean,
    decode_mysql_datetime,
    decode_epoch_millis,
    normalize_operation
)


def encode_decimal(number):

    size = max(
        1,
        (number.bit_length() + 8) // 8
    )

    raw = number.to_bytes(
        size,
        byteorder="big",
        signed=True
    )

    return base64.b64encode(
        raw
    ).decode("ascii")


class CDCTypesTest(unittest.TestCase):

    def test_01_actual_user_ids(self):

        cases = {
            "AQ==": 1,
            "Ag==": 2,
            "Aw==": 3,
            "BA==": 4
        }

        for raw, expected in cases.items():

            self.assertEqual(
                decode_unsigned_decimal(raw),
                Decimal(expected)
            )

    def test_02_unsigned_boundaries(self):

        for value in [
            0,
            127,
            128,
            2**63 - 1,
            2**63,
            UINT64_MAX
        ]:

            self.assertEqual(
                decode_unsigned_decimal(
                    encode_decimal(value)
                ),
                Decimal(value)
            )

    def test_03_invalid_decimal(self):

        for value in [
            "",
            "INVALID!",
            "/w==",
            123,
            encode_decimal(UINT64_MAX + 1)
        ]:

            with self.assertRaises(ValueError):

                decode_unsigned_decimal(
                    value
                )

    def test_04_boolean(self):

        self.assertIs(
            decode_boolean(0),
            False
        )

        self.assertIs(
            decode_boolean(1),
            True
        )

        self.assertIs(
            decode_boolean(True),
            True
        )

        self.assertIs(
            decode_boolean(False),
            False
        )

    def test_05_invalid_boolean(self):

        for value in [
            -1, 2, "1", "true", 1.0
        ]:

            with self.assertRaises(ValueError):

                decode_boolean(value)

    def test_06_mysql_datetime(self):

        result = decode_mysql_datetime(
            1795924922858355
        )

        self.assertIsNone(result.tzinfo)

        self.assertEqual(
            result.microsecond,
            858355
        )

        self.assertEqual(
            result,
            datetime(1970, 1, 1)
            + timedelta(
                microseconds=1795924922858355
            )
        )

    def test_07_epoch_millis(self):

        result = decode_epoch_millis(
            1795892522000
        )

        self.assertEqual(
            result.tzinfo,
            timezone.utc
        )

        self.assertEqual(
            result,
            datetime(
                1970, 1, 1,
                tzinfo=timezone.utc
            )
            + timedelta(
                milliseconds=1795892522000
            )
        )

    def test_08_actual_timezone_alignment(self):

        mysql_time = decode_mysql_datetime(
            1795924922858355
        )

        source_time = decode_epoch_millis(
            1795892522000
        )

        kst = timezone(
            timedelta(hours=9)
        )

        source_local = (
            source_time.astimezone(kst)
            .replace(tzinfo=None)
        )

        difference = abs(
            (mysql_time - source_local)
            .total_seconds()
        )

        self.assertLess(difference, 1)

        print("\nMYSQL_DATETIME:", mysql_time)

        print("SOURCE_UTC:", source_time)

        print("SOURCE_KST:", source_local)

        print(
            "TIME_DIFFERENCE_SECONDS:",
            difference
        )

    def test_09_operations(self):

        cases = {
            "c": "INSERT",
            "u": "UPDATE",
            "d": "DELETE",
            "r": "SNAPSHOT"
        }

        for raw, expected in cases.items():

            self.assertEqual(
                normalize_operation(raw),
                expected
            )

        self.assertEqual(
            normalize_operation(None, True),
            "TOMBSTONE"
        )

    def test_10_invalid_operations(self):

        for value in [
            None, "", "x", "DELETE"
        ]:

            with self.assertRaises(ValueError):

                normalize_operation(value)

        with self.assertRaises(ValueError):

            normalize_operation("d", True)

    def test_11_null_handling(self):

        functions = [
            decode_unsigned_decimal,
            decode_boolean,
            decode_mysql_datetime,
            decode_epoch_millis
        ]

        for function in functions:

            self.assertIsNone(
                function(None)
            )

    def test_12_invalid_timestamp(self):

        functions = [
            decode_mysql_datetime,
            decode_epoch_millis
        ]

        for function in functions:

            for value in [
                True, 1.5, "1234"
            ]:

                with self.assertRaises(ValueError):

                    function(value)


if __name__ == "__main__":

    unittest.main(verbosity=2)
