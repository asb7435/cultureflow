import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from src.ingestion import collect_seoul_events as collector
from src.ingestion import upload_bronze as loader

from src.common.s3_client import get_s3_client


TEST_RUN_ID = "20261128T152747363566Z"
TOTAL_ROWS = 2005


# ==========================================
# 1. Mock API
# ==========================================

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
            for index in range(start, end + 1)
        ]
    }


# ==========================================
# 2. 테스트 환경 구성
# ==========================================

class BronzeRecoveryTest(unittest.TestCase):

    def setUp(self):

        self.temp_root = TemporaryDirectory()

        self.addCleanup(
            self.temp_root.cleanup
        )

        self.raw_dir = (
            Path(self.temp_root.name) / "seoul"
        )

        self.bucket = (
            "cultureflow-test-"
            + uuid4().hex
        )

        self.s3 = get_s3_client()

        self.s3.create_bucket(
            Bucket=self.bucket
        )

        self.addCleanup(
            self.cleanup_bucket
        )

        self.prefix = (
            "seoul/cultural_events/"
            "ingest_date=2026-11-29/"
            f"run_id={TEST_RUN_ID}"
        )

        self.success_key = (
            f"{self.prefix}/_SUCCESS.json"
        )

        patches = [
            patch.object(
                collector,
                "RAW_DIR",
                self.raw_dir
            ),

            patch.object(
                loader,
                "RAW_DIR",
                self.raw_dir
            ),

            patch.object(
                loader,
                "BUCKET",
                self.bucket
            ),

            patch.object(
                loader,
                "get_s3_client",
                return_value=self.s3
            )
        ]

        for patcher in patches:

            patcher.start()

            self.addCleanup(
                patcher.stop
            )

        with patch.object(
            collector,
            "fetch_events",
            side_effect=mock_fetch
        ), patch.object(
            collector.time,
            "sleep",
            return_value=None
        ):

            self.collection = (
                collector.collect_all_events(
                    TEST_RUN_ID
                )
            )

        print(
            "\n[TEST BUCKET]",
            self.bucket
        )


    # ======================================
    # 3. 테스트 환경 정리
    # ======================================

    def cleanup_bucket(self):

        if not self.bucket.startswith(
            "cultureflow-test-"
        ):

            raise RuntimeError(
                "테스트 버킷 이름 검증 실패"
            )

        paginator = self.s3.get_paginator(
            "list_objects_v2"
        )

        keys = [
            item["Key"]
            for page in paginator.paginate(
                Bucket=self.bucket
            )
            for item in page.get("Contents", [])
        ]

        for key in keys:

            self.s3.delete_object(
                Bucket=self.bucket,
                Key=key
            )

        self.s3.delete_bucket(
            Bucket=self.bucket
        )

        print(
            "[CLEANUP] Test bucket removed:",
            self.bucket
        )


    def list_keys(self):

        paginator = self.s3.get_paginator(
            "list_objects_v2"
        )

        return {
            item["Key"]
            for page in paginator.paginate(
                Bucket=self.bucket
            )
            for item in page.get("Contents", [])
        }


    def verify_completed_upload(self, report):

        self.assertEqual(
            report["status"],
            "SUCCESS"
        )

        self.assertEqual(
            report["total_rows"],
            TOTAL_ROWS
        )

        self.assertEqual(
            report["file_count"],
            3
        )

        expected_keys = {
            f"{self.prefix}/{item['file']}"
            for item in report["files"]
        }

        expected_keys.add(
            self.success_key
        )

        self.assertEqual(
            self.list_keys(),
            expected_keys
        )

        remote_manifest = json.loads(
            loader.read_remote_object(
                self.s3,
                self.success_key
            )
        )

        self.assertEqual(
            remote_manifest,
            report
        )

        for item in report["files"]:

            key = (
                f"{self.prefix}/{item['file']}"
            )

            raw_bytes = loader.read_remote_object(
                self.s3,
                key
            )

            self.assertEqual(
                loader.sha256(raw_bytes),
                item["sha256"]
            )

            self.assertEqual(
                len(raw_bytes),
                item["size_bytes"]
            )


    # ======================================
    # TEST 01. 부분 적재 후 재실행
    # ======================================

    def test_01_partial_upload_recovery(self):

        original_put = self.s3.put_object

        def failing_put(**kwargs):

            if kwargs["Key"].endswith(
                "page_1001_2000.json"
            ):

                raise RuntimeError(
                    "TEST_UPLOAD_FAILURE"
                )

            return original_put(**kwargs)

        with patch.object(
            self.s3,
            "put_object",
            side_effect=failing_put
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "TEST_UPLOAD_FAILURE"
            ):

                loader.upload_bronze(
                    TEST_RUN_ID
                )

        first_key = (
            f"{self.prefix}/page_1_1000.json"
        )

        self.assertEqual(
            self.list_keys(),
            {first_key}
        )

        self.assertNotIn(
            self.success_key,
            self.list_keys()
        )

        first_bytes = loader.read_remote_object(
            self.s3,
            first_key
        )

        print(
            "[PASS] Partial upload detected"
        )

        print(
            "[PASS] Success manifest absent"
        )

        # 장애 제거 후 동일 배치 재실행
        with patch.object(
            self.s3,
            "put_object",
            wraps=original_put
        ) as put:

            report = loader.upload_bronze(
                TEST_RUN_ID
            )

            uploaded_keys = {
                call.kwargs["Key"]
                for call in put.call_args_list
            }

        expected_uploads = {
            f"{self.prefix}/page_1001_2000.json",
            f"{self.prefix}/page_2001_2005.json",
            self.success_key
        }

        self.assertEqual(
            uploaded_keys,
            expected_uploads
        )

        self.assertEqual(
            loader.read_remote_object(
                self.s3,
                first_key
            ),
            first_bytes
        )

        self.verify_completed_upload(
            report
        )

        print(
            "[PASS] Existing object reused"
        )

        print(
            "[PASS] Missing objects recovered"
        )


    # ======================================
    # TEST 02. 완료 배치 재적재 방지
    # ======================================

    def test_02_completed_batch_skip(self):

        first_report = loader.upload_bronze(
            TEST_RUN_ID
        )

        with patch.object(
            self.s3,
            "put_object",
            side_effect=AssertionError(
                "Completed batch must not be rewritten"
            )
        ) as put:

            second_report = loader.upload_bronze(
                TEST_RUN_ID
            )

            put.assert_not_called()

        self.assertEqual(
            first_report,
            second_report
        )

        self.verify_completed_upload(
            second_report
        )

        print(
            "[PASS] Completed batch unchanged"
        )


    # ======================================
    # TEST 03. 기존 원격 파일 충돌 감지
    # ======================================

    def test_03_remote_object_conflict(self):

        key = (
            f"{self.prefix}/page_1_1000.json"
        )

        corrupted_bytes = b"TEST_CORRUPTED_DATA"

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=corrupted_bytes
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "기존 원격 파일 충돌"
        ):

            loader.upload_bronze(
                TEST_RUN_ID
            )

        self.assertNotIn(
            self.success_key,
            self.list_keys()
        )

        self.assertEqual(
            loader.read_remote_object(
                self.s3,
                key
            ),
            corrupted_bytes
        )

        print(
            "[PASS] Conflicting object detected"
        )

        print(
            "[PASS] Conflicting object preserved"
        )


    # ======================================
    # TEST 04. 완료 배치 파일 손상 감지
    # ======================================

    def test_04_completed_batch_corruption(self):

        loader.upload_bronze(
            TEST_RUN_ID
        )

        key = (
            f"{self.prefix}/page_1_1000.json"
        )

        corrupted_bytes = b"TEST_CORRUPTED_DATA"

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=corrupted_bytes
        )

        with patch.object(
            self.s3,
            "put_object",
            side_effect=AssertionError(
                "Corrupted batch must not be overwritten"
            )
        ) as put:

            with self.assertRaisesRegex(
                RuntimeError,
                "원격 파일 무결성 오류"
            ):

                loader.upload_bronze(
                    TEST_RUN_ID
                )

            put.assert_not_called()

        print(
            "[PASS] Completed batch corruption detected"
        )


if __name__ == "__main__":

    unittest.main(verbosity=2)
