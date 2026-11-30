
import argparse
import hashlib
import json
import re

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError

from src.common.s3_client import get_s3_client


RAW_DIR = Path("data/raw/seoul")
BUCKET = "bronze"


def sha256(data):

    return hashlib.sha256(data).hexdigest()


def validate_run_id(run_id):

    if not re.fullmatch(
        r"\d{8}T\d{12}Z", run_id
    ):
        raise ValueError(
            f"잘못된 run_id 형식: {run_id}"
        )

    return datetime.strptime(
        run_id,
        "%Y%m%dT%H%M%S%fZ"
    ).replace(
        tzinfo=ZoneInfo("UTC")
    ).astimezone(
        ZoneInfo("Asia/Seoul")
    ).date().isoformat()


def validate_collection(run_id, ingest_date):

    run_dir = RAW_DIR / run_id

    manifest_path = run_dir / "_COLLECTED.json"

    if not manifest_path.is_file():

        raise RuntimeError(
            "수집 완료 Manifest 없음: "
            f"{manifest_path}"
        )

    report = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    # 1. Manifest 기본 정보 검증
    if (
        report["status"] != "SUCCESS"
        or report["run_id"] != run_id
        or report["ingest_date"] != ingest_date
        or report["source_system"] != "SEOUL"
    ):
        raise RuntimeError(
            "수집 Manifest 기본 정보 불일치"
        )

    files = sorted(
        report["files"],
        key=lambda item: item["start"]
    )

    if not files or len(files) != report["file_count"]:

        raise RuntimeError(
            "Manifest 파일 개수 불일치"
        )

    expected_names = {
        item["file"] for item in files
    }

    actual_names = {
        file.name
        for file in run_dir.glob("page_*.json")
    }

    if (
        expected_names != actual_names
        or len(expected_names) != len(files)
    ):
        raise RuntimeError(
            "Manifest 파일 목록 불일치"
        )

    total_rows = 0
    next_start = 1

    # 2. 페이지 범위 및 파일 무결성 검증
    for item in files:

        start = item["start"]
        end = item["end"]

        if start != next_start or end < start:

            raise RuntimeError(
                f"페이지 범위 불연속: {start}~{end}"
            )

        expected_name = f"page_{start}_{end}.json"

        if item["file"] != expected_name:

            raise RuntimeError(
                "페이지 파일명 불일치"
            )

        file = run_dir / item["file"]
        raw_bytes = file.read_bytes()

        if len(raw_bytes) != item["size_bytes"]:

            raise RuntimeError(
                f"파일 크기 불일치: {file.name}"
            )

        if sha256(raw_bytes) != item["sha256"]:

            raise RuntimeError(
                f"파일 해시 불일치: {file.name}"
            )

        payload = json.loads(
            raw_bytes
        )["culturalEventInfo"]

        rows = len(payload["row"])

        if (
            rows != item["rows"]
            or rows != end - start + 1
            or payload["list_total_count"]
                != report["expected_rows"]
        ):
            raise RuntimeError(
                f"페이지 건수 불일치: {file.name}"
            )

        total_rows += rows
        next_start = end + 1

        print(
            f"[LOCAL VERIFIED] {file.name} | "
            f"{rows:,}건"
        )

    # 3. 전체 건수 검증
    if (
        total_rows != report["total_rows"]
        or total_rows != report["expected_rows"]
        or next_start - 1 != total_rows
    ):
        raise RuntimeError(
            "전체 수집 건수 불일치"
        )

    print("\n[PASS] 로컬 수집 데이터 검증 완료")
    print(f"전체 파일: {len(files)}개")
    print(f"전체 건수: {total_rows:,}건")

    return report, files


def read_remote_object(s3, key):

    try:

        response = s3.get_object(
            Bucket=BUCKET,
            Key=key
        )

        body = response["Body"]

        try:
            return body.read()
        finally:
            body.close()

    except ClientError as error:

        code = error.response["Error"]["Code"]

        if code in ("NoSuchKey", "404", "NotFound"):
            return None

        raise


def verify_remote_files(s3, prefix, files):

    expected_keys = {
        f"{prefix}/{item['file']}"
        for item in files
    }

    actual_keys = set()

    paginator = s3.get_paginator(
        "list_objects_v2"
    )

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=f"{prefix}/"
    ):

        for obj in page.get("Contents", []):

            key = obj["Key"]

            if key != f"{prefix}/_SUCCESS.json":
                actual_keys.add(key)

    if expected_keys != actual_keys:

        raise RuntimeError(
            "원격 객체 목록 불일치"
        )

    for item in files:

        key = f"{prefix}/{item['file']}"

        remote_bytes = read_remote_object(
            s3, key
        )

        if (
            remote_bytes is None
            or len(remote_bytes) != item["size_bytes"]
            or sha256(remote_bytes) != item["sha256"]
        ):
            raise RuntimeError(
                f"원격 파일 무결성 오류: {key}"
            )

        print(
            f"[REMOTE VERIFIED] "
            f"{item['file']} | SHA-256 일치"
        )


def upload_bronze(run_id):

    ingest_date = validate_run_id(run_id)

    collection, files = validate_collection(
        run_id, ingest_date
    )

    run_dir = RAW_DIR / run_id

    prefix = (
        "seoul/cultural_events/"
        f"ingest_date={ingest_date}/"
        f"run_id={run_id}"
    )

    success_key = f"{prefix}/_SUCCESS.json"

    s3 = get_s3_client()

    report = {
        "manifest_version": 2,
        "run_id": run_id,
        "ingest_date": ingest_date,
        "source_system": "SEOUL",
        "status": "SUCCESS",
        "bucket": BUCKET,
        "prefix": prefix,
        "file_count": len(files),
        "total_rows": collection["total_rows"],
        "files": files
    }

    # 4. 이미 성공한 Bronze 배치 확인
    existing_manifest = read_remote_object(
        s3, success_key
    )

    if existing_manifest is not None:

        existing_report = json.loads(
            existing_manifest
        )

        if existing_report != report:

            raise RuntimeError(
                "기존 Bronze Manifest와 불일치. "
                "성공 배치는 덮어쓰지 않습니다."
            )

        verify_remote_files(
            s3, prefix, files
        )

        print(
            "\n[SKIP] 이미 적재 완료된 Bronze 배치"
        )
        print("RUN_ID:", run_id)
        print("TOTAL_ROWS:", report["total_rows"])

        return report

    # 5. 파일별 업로드
    for item in files:

        file = run_dir / item["file"]
        key = f"{prefix}/{item['file']}"

        raw_bytes = file.read_bytes()

        if sha256(raw_bytes) != item["sha256"]:

            raise RuntimeError(
                f"업로드 직전 파일 변경 감지: {file.name}"
            )

        existing_bytes = read_remote_object(
            s3, key
        )

        if existing_bytes is not None:

            if sha256(existing_bytes) != item["sha256"]:

                raise RuntimeError(
                    f"기존 원격 파일 충돌: {key}"
                )

            print(
                f"[REUSE] {file.name}"
            )

            continue

        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=raw_bytes,
            ContentType="application/json",
            Metadata={
                "sha256": item["sha256"]
            }
        )

        print(
            f"[UPLOADED] {file.name} | "
            f"{item['rows']:,}건"
        )

    # 6. 전체 원격 객체 검증
    verify_remote_files(
        s3, prefix, files
    )

    # 7. 모든 검증 성공 후 Manifest 기록
    s3.put_object(
        Bucket=BUCKET,
        Key=success_key,
        Body=json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ).encode("utf-8"),
        ContentType="application/json"
    )

    print("\n===== Bronze 적재 완료 =====")
    print(f"업로드 파일: {len(files)}개")
    print(
        f"전체 적재 건수: "
        f"{report['total_rows']:,}건"
    )
    print(f"저장 경로: s3://{BUCKET}/{prefix}")
    print("RUN_ID:", run_id)
    print("[SUCCESS] Bronze Manifest 검증 완료")

    return report


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="CultureFlow Bronze Loader V2"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    upload_bronze(args.run_id)
