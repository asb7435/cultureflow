import fcntl
import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.ingestion import collect_seoul_events as collector


TEST_RUN_ID = "20261128T152747363566Z"

TOTAL_ROWS = 2005


def mock_fetch(start, end):

    return {
        "list_total_count": TOTAL_ROWS,
        "RESULT": {
            "CODE": "INFO-000"
        },
        "row": [
            {
                "TITLE": f"Test Event {index}"
            }
            for index in range(
                start,
                end + 1
            )
        ]
    }


def failing_fetch(start, end):

    if start == 1001:

        raise RuntimeError(
            "TEST_API_FAILURE"
        )

    return mock_fetch(
        start,
        end
    )


class CollectionRecoveryTest(unittest.TestCase):

    def setUp(self):

        self.temp_root = TemporaryDirectory()

        self.addCleanup(
            self.temp_root.cleanup
        )

        self.raw_dir = (
            Path(self.temp_root.name)
            / "seoul"
        )

        self.raw_patch = patch.object(
            collector,
            "RAW_DIR",
            self.raw_dir
        )

        self.raw_patch.start()

        self.addCleanup(
            self.raw_patch.stop
        )

        self.sleep_patch = patch.object(
            collector.time,
            "sleep",
            return_value=None
        )

        self.sleep_patch.start()

        self.addCleanup(
            self.sleep_patch.stop
        )

    def collect_successfully(self):

        with patch.object(
            collector,
            "fetch_events",
            side_effect=mock_fetch
        ):

            return collector.collect_all_events(
                TEST_RUN_ID
            )

    def test_01_normal_collection(self):

        report = self.collect_successfully()

        self.assertEqual(
            report["total_rows"],
            TOTAL_ROWS
        )

        self.assertEqual(
            report["file_count"],
            3
        )

        self.assertTrue(
            (
                self.raw_dir
                / TEST_RUN_ID
                / "_COLLECTED.json"
            ).is_file()
        )

    def test_02_completed_batch_skip(self):

        first_report = (
            self.collect_successfully()
        )

        with patch.object(
            collector,
            "fetch_events",
            side_effect=AssertionError(
                "API must not be called"
            )
        ) as fetch:

            second_report = (
                collector.collect_all_events(
                    TEST_RUN_ID
                )
            )

            fetch.assert_not_called()

        self.assertEqual(
            first_report,
            second_report
        )

    def test_03_api_failure(self):

        with patch.object(
            collector,
            "fetch_events",
            side_effect=failing_fetch
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "TEST_API_FAILURE"
            ):

                collector.collect_all_events(
                    TEST_RUN_ID
                )

        self.assertFalse(
            (
                self.raw_dir
                / TEST_RUN_ID
            ).exists()
        )

        self.assertFalse(
            (
                self.raw_dir
                / f".{TEST_RUN_ID}.tmp"
            ).exists()
        )

        recovery_dir = (
            self.raw_dir
            / "_recovery"
            / TEST_RUN_ID
        )

        attempts = list(
            recovery_dir.iterdir()
        )

        self.assertEqual(
            len(attempts),
            1
        )

        self.assertTrue(
            (
                attempts[0]
                / "page_1_1000.json"
            ).is_file()
        )

        failure_report = json.loads(
            (
                attempts[0]
                / "_FAILED.json"
            ).read_text(
                encoding="utf-8"
            )
        )

        self.assertEqual(
            failure_report["status"],
            "FAILED"
        )

    def test_04_retry_after_failure(self):

        with patch.object(
            collector,
            "fetch_events",
            side_effect=failing_fetch
        ):

            with self.assertRaises(
                RuntimeError
            ):

                collector.collect_all_events(
                    TEST_RUN_ID
                )

        report = self.collect_successfully()

        self.assertEqual(
            report["status"],
            "SUCCESS"
        )

        self.assertEqual(
            report["total_rows"],
            TOTAL_ROWS
        )

    def test_05_recover_stale_temp(self):

        temp_dir = (
            self.raw_dir
            / f".{TEST_RUN_ID}.tmp"
        )

        temp_dir.mkdir(
            parents=True
        )

        (
            temp_dir / "page_1_1000.json"
        ).write_text(
            "incomplete test data",
            encoding="utf-8"
        )

        report = self.collect_successfully()

        self.assertEqual(
            report["total_rows"],
            TOTAL_ROWS
        )

        self.assertFalse(
            temp_dir.exists()
        )

        attempts = list(
            (
                self.raw_dir
                / "_recovery"
                / TEST_RUN_ID
            ).iterdir()
        )

        self.assertEqual(
            len(attempts),
            1
        )

        self.assertEqual(
            (
                attempts[0]
                / "page_1_1000.json"
            ).read_text(
                encoding="utf-8"
            ),
            "incomplete test data"
        )

    def test_06_concurrent_batch_blocked(self):

        lock_dir = (
            self.raw_dir / "_locks"
        )

        lock_dir.mkdir(
            parents=True
        )

        lock_path = (
            lock_dir
            / f"{TEST_RUN_ID}.lock"
        )

        with lock_path.open("a+") as lock:

            fcntl.flock(
                lock.fileno(),
                fcntl.LOCK_EX
                | fcntl.LOCK_NB
            )

            with self.assertRaisesRegex(
                RuntimeError,
                "BATCH_LOCKED"
            ):

                collector.collect_all_events(
                    TEST_RUN_ID
                )

    def test_07_corrupted_completed_batch(self):

        self.collect_successfully()

        target_file = (
            self.raw_dir
            / TEST_RUN_ID
            / "page_1_1000.json"
        )

        target_file.write_text(
            "corrupted data",
            encoding="utf-8"
        )

        with patch.object(
            collector,
            "fetch_events"
        ) as fetch:

            with self.assertRaises(
                RuntimeError
            ):

                collector.collect_all_events(
                    TEST_RUN_ID
                )

            fetch.assert_not_called()

        self.assertEqual(
            target_file.read_text(
                encoding="utf-8"
            ),
            "corrupted data"
        )


if __name__ == "__main__":

    unittest.main(verbosity=2)
