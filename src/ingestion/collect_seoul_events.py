import argparse
import fcntl
import hashlib
import json
import re
import time

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

from src.ingestion.seoul_api import fetch_events


PAGE_SIZE = 1000

RAW_DIR = Path("data/raw/seoul")


# ==========================================
# 1. 배치 ID 관리
# ==========================================

def generate_run_id():

    return datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )


def validate_run_id(run_id):

    if not re.fullmatch(
        r"[0-9]{8}T[0-9]{12}Z",
        run_id
    ):
        raise ValueError(
            f"잘못된 run_id 형식: {run_id}"
        )

    return datetime.strptime(
        run_id,
        "%Y%m%dT%H%M%S%fZ"
    ).replace(tzinfo=timezone.utc)


def sha256(raw_bytes):

    return hashlib.sha256(
        raw_bytes
    ).hexdigest()


# ==========================================
# 2. 완료된 수집 데이터 검증
# ==========================================

def validate_completed_batch(
    output_dir,
    run_id,
    ingest_date
):

    manifest_path = (
        output_dir / "_COLLECTED.json"
    )

    if not manifest_path.is_file():

        raise RuntimeError(
            "수집 완료 Manifest 없음"
        )

    report = json.loads(
        manifest_path.read_text(
            encoding="utf-8"
        )
    )

    if (
        report.get("status") != "SUCCESS"
        or report.get("run_id") != run_id
        or report.get("source_system") != "SEOUL"
        or report.get("ingest_date")
            != ingest_date.isoformat()
        or report.get("page_size") != PAGE_SIZE
    ):

        raise RuntimeError(
            "수집 Manifest 기본 정보 불일치"
        )

    files = sorted(
        report["files"],
        key=lambda item: item["start"]
    )

    if (
        not files
        or len(files) != report["file_count"]
    ):

        raise RuntimeError(
            "Manifest 파일 개수 불일치"
        )

    expected_names = {
        item["file"]
        for item in files
    }

    actual_names = {
        path.name
        for path in output_dir.glob(
            "page_*.json"
        )
    }

    if (
        expected_names != actual_names
        or len(expected_names) != len(files)
    ):

        raise RuntimeError(
            "수집 파일 목록 불일치"
        )

    total_rows = 0

    next_start = 1

    for item in files:

        start = item["start"]
        end = item["end"]

        if start != next_start or end < start:

            raise RuntimeError(
                "페이지 범위 불연속"
            )

        expected_name = (
            f"page_{start}_{end}.json"
        )

        if item["file"] != expected_name:

            raise RuntimeError(
                "페이지 파일명 불일치"
            )

        file_path = (
            output_dir / expected_name
        )

        raw_bytes = file_path.read_bytes()

        if len(raw_bytes) != item["size_bytes"]:

            raise RuntimeError(
                f"파일 크기 불일치: {expected_name}"
            )

        if sha256(raw_bytes) != item["sha256"]:

            raise RuntimeError(
                f"파일 해시 불일치: {expected_name}"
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
                f"페이지 건수 불일치: {expected_name}"
            )

        total_rows += rows

        next_start = end + 1

    if (
        total_rows <= 0
        or total_rows != report["expected_rows"]
        or total_rows != report["total_rows"]
        or next_start - 1 != total_rows
    ):

        raise RuntimeError(
            "전체 수집 건수 불일치"
        )

    print(
        "[PASS] Collection integrity validation"
    )

    return report


# ==========================================
# 3. 실패한 임시 데이터 격리
# ==========================================

def archive_failed_batch(
    temp_dir,
    run_id,
    reason
):

    if not temp_dir.exists():

        return None

    recovery_dir = (
        RAW_DIR / "_recovery" / run_id
    )

    recovery_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    attempt_id = (
        generate_run_id()
        + "_"
        + uuid4().hex[:8]
    )

    archive_dir = recovery_dir / attempt_id

    temp_dir.rename(archive_dir)

    failure_report = {
        "run_id": run_id,
        "attempt_id": attempt_id,
        "status": "FAILED",
        "reason": reason,
        "archived_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "page_file_count": len(
            list(
                archive_dir.glob("page_*.json")
            )
        )
    }

    (
        archive_dir / "_FAILED.json"
    ).write_text(
        json.dumps(
            failure_report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print(
        "[RECOVERY] Failed batch archived:",
        archive_dir
    )

    return archive_dir


# ==========================================
# 4. 신규 데이터 수집
# ==========================================

def collect_new_batch(
    run_id,
    ingest_date,
    temp_dir,
    output_dir
):

    temp_dir.mkdir(
        parents=True,
        exist_ok=False
    )

    started_at = datetime.now(
        timezone.utc
    )

    first_response = fetch_events(1, 1)

    total_count = first_response[
        "list_total_count"
    ]

    if (
        type(total_count) is not int
        or total_count <= 0
    ):

        raise RuntimeError(
            "유효한 원천 수집 대상 없음"
        )

    collected_count = 0

    manifest_files = []

    print("RUN_ID:", run_id)
    print("INGEST_DATE:", ingest_date)

    print(
        f"전체 수집 대상: {total_count:,}건"
    )

    for start in range(
        1,
        total_count + 1,
        PAGE_SIZE
    ):

        end = min(
            start + PAGE_SIZE - 1,
            total_count
        )

        data = fetch_events(
            start,
            end
        )

        rows = data["row"]

        expected_count = end - start + 1

        if not isinstance(rows, list):

            raise RuntimeError(
                "API row 응답 형식 오류"
            )

        if len(rows) != expected_count:

            raise RuntimeError(
                f"페이지 수집 건수 불일치: "
                f"{start}~{end}"
            )

        if data["list_total_count"] != total_count:

            raise RuntimeError(
                "수집 중 원천 전체 건수 변경"
            )

        output_file = (
            temp_dir
            / f"page_{start}_{end}.json"
        )

        raw_bytes = json.dumps(
            {"culturalEventInfo": data},
            ensure_ascii=False,
            indent=2
        ).encode("utf-8")

        output_file.write_bytes(
            raw_bytes
        )

        manifest_files.append({
            "file": output_file.name,
            "start": start,
            "end": end,
            "rows": len(rows),
            "size_bytes": len(raw_bytes),
            "sha256": sha256(raw_bytes)
        })

        collected_count += len(rows)

        print(
            f"[COLLECTED] {start}~{end} | "
            f"수신: {len(rows):,}건 | "
            f"누적: {collected_count:,}건"
        )

        time.sleep(0.5)

    if collected_count != total_count:

        raise RuntimeError(
            "전체 수집 건수 불일치"
        )

    completed_at = datetime.now(
        timezone.utc
    )

    report = {
        "run_id": run_id,
        "ingest_date": ingest_date.isoformat(),
        "source_system": "SEOUL",
        "status": "SUCCESS",
        "page_size": PAGE_SIZE,
        "file_count": len(manifest_files),
        "expected_rows": total_count,
        "total_rows": collected_count,
        "started_at": started_at.isoformat(),
        "completed_at": completed_at.isoformat(),
        "duration_seconds": (
            completed_at - started_at
        ).total_seconds(),
        "files": manifest_files
    }

    manifest_path = (
        temp_dir / "_COLLECTED.json"
    )

    manifest_path.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    # 최종 경로로 이동하기 전에 검증
    validate_completed_batch(
        temp_dir,
        run_id,
        ingest_date
    )

    if output_dir.exists():

        raise RuntimeError(
            "최종 배치 경로 충돌"
        )

    temp_dir.rename(output_dir)

    print("\n===== 전체 데이터 수집 완료 =====")

    print(
        f"최종 수집 건수: "
        f"{collected_count:,}건"
    )

    print(
        f"수집 파일: "
        f"{len(manifest_files)}개"
    )

    print(
        f"소요 시간: "
        f"{report['duration_seconds']:.2f}초"
    )

    print("저장 위치:", output_dir)
    print("RUN_ID:", run_id)

    print("[SUCCESS] Collection completed")

    return report


# ==========================================
# 5. 배치 잠금 및 복구 관리
# ==========================================

def collect_all_events(run_id):

    run_datetime = validate_run_id(
        run_id
    )

    ingest_date = run_datetime.astimezone(
        ZoneInfo("Asia/Seoul")
    ).date()

    RAW_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    lock_dir = RAW_DIR / "_locks"

    lock_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    lock_path = (
        lock_dir / f"{run_id}.lock"
    )

    output_dir = RAW_DIR / run_id

    temp_dir = (
        RAW_DIR / f".{run_id}.tmp"
    )

    with lock_path.open("a+") as lock_file:

        try:

            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_EX
                | fcntl.LOCK_NB
            )

        except BlockingIOError:

            raise RuntimeError(
                f"BATCH_LOCKED: {run_id}"
            ) from None

        print(
            "[PASS] Batch lock acquired"
        )

        try:

            # 이미 완료된 배치는 재수집하지 않는다.
            if output_dir.exists():

                report = validate_completed_batch(
                    output_dir,
                    run_id,
                    ingest_date
                )

                print(
                    "[SKIP] 이미 수집 완료된 배치"
                )

                print("RUN_ID:", run_id)

                print(
                    "TOTAL_ROWS:",
                    report["total_rows"]
                )

                return report

            # 이전 비정상 종료 시 남겨진 데이터
            if temp_dir.exists():

                archive_failed_batch(
                    temp_dir,
                    run_id,
                    reason="INCOMPLETE_PREVIOUS_ATTEMPT"
                )

            try:

                return collect_new_batch(
                    run_id,
                    ingest_date,
                    temp_dir,
                    output_dir
                )

            except Exception as error:

                if temp_dir.exists():

                    archive_failed_batch(
                        temp_dir,
                        run_id,
                        reason=type(error).__name__
                    )

                print(
                    "[FAILED] Collection:",
                    type(error).__name__
                )

                raise

        finally:

            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_UN
            )

            print(
                "[PASS] Batch lock released"
            )


# ==========================================
# 6. CLI
# ==========================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="CultureFlow Seoul API Collector V3"
    )

    parser.add_argument(
        "--run-id",
        default=None,
        help="원천 수집 배치 ID"
    )

    args = parser.parse_args()

    run_id = (
        args.run_id
        or generate_run_id()
    )

    collect_all_events(run_id)
