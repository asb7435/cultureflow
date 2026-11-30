
import argparse
import json
import re

from datetime import datetime, timezone, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BRONZE_ROOT = "s3a://bronze/seoul/cultural_events"

KST = timezone(timedelta(hours=9))


# ==========================================
# 1. 배치 ID 검증 및 수집 날짜 계산
# ==========================================

def get_ingest_date(run_id):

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
        tzinfo=timezone.utc
    ).astimezone(KST).date().isoformat()


# ==========================================
# 2. Bronze 저장 경로 생성
# ==========================================

def get_bronze_path(run_id):

    ingest_date = get_ingest_date(run_id)

    return (
        f"{BRONZE_ROOT}/"
        f"ingest_date={ingest_date}/"
        f"run_id={run_id}"
    )


# ==========================================
# 3. Hadoop FileSystem 직접 접근
# ==========================================

def read_manifest_file(spark, manifest_path):

    jvm = spark._jvm

    hadoop_conf = (
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    path = jvm.org.apache.hadoop.fs.Path(
        manifest_path
    )

    fs = path.getFileSystem(hadoop_conf)

    if not fs.exists(path):
        raise RuntimeError(
            f"Bronze Manifest 파일 없음: {manifest_path}"
        )

    stream = fs.open(path)

    try:

        content = (
            jvm.org.apache.commons.io.IOUtils.toString(
                stream,
                "UTF-8"
            )
        )

        return json.loads(content)

    finally:

        stream.close()


# ==========================================
# 4. Bronze Manifest 읽기 및 검증
# ==========================================

def load_manifest(spark, run_id):

    ingest_date = get_ingest_date(run_id)

    bronze_path = get_bronze_path(run_id)

    manifest_path = (
        f"{bronze_path}/_SUCCESS.json"
    )

    # Spark 숨김 파일 필터링을 우회하여 읽기
    manifest = read_manifest_file(
        spark,
        manifest_path
    )

    expected_prefix = (
        "seoul/cultural_events/"
        f"ingest_date={ingest_date}/"
        f"run_id={run_id}"
    )

    # Manifest 기본 정보 검증
    expected_fields = {
        "manifest_version": 2,
        "run_id": run_id,
        "ingest_date": ingest_date,
        "source_system": "SEOUL",
        "status": "SUCCESS",
        "bucket": "bronze",
        "prefix": expected_prefix
    }

    for key, expected in expected_fields.items():

        if manifest.get(key) != expected:

            raise RuntimeError(
                f"Manifest 정보 불일치: {key}"
            )

    files = sorted(
        manifest["files"],
        key=lambda item: item["start"]
    )

    if (
        not files
        or len(files) != manifest["file_count"]
    ):

        raise RuntimeError(
            "Manifest 파일 개수 불일치"
        )

    # Pagination 연속성 검증
    next_start = 1
    total_rows = 0
    file_paths = []

    for item in files:

        start = item["start"]
        end = item["end"]

        expected_name = (
            f"page_{start}_{end}.json"
        )

        if (
            start != next_start
            or end < start
            or item["file"] != expected_name
            or item["rows"] != end - start + 1
        ):

            raise RuntimeError(
                f"페이지 범위 오류: {item}"
            )

        if not re.fullmatch(
            r"[a-f0-9]{64}",
            item["sha256"]
        ):

            raise RuntimeError(
                "잘못된 SHA-256 형식"
            )

        if item["size_bytes"] <= 0:

            raise RuntimeError(
                "잘못된 파일 크기"
            )

        file_paths.append(
            f"{bronze_path}/{item['file']}"
        )

        next_start = end + 1
        total_rows += item["rows"]

    if total_rows != manifest["total_rows"]:

        raise RuntimeError(
            "Manifest 전체 건수 불일치"
        )

    print("\n===== Bronze Manifest 검증 =====")
    print("RUN_ID:", run_id)
    print("INGEST_DATE:", ingest_date)
    print("MANIFEST_VERSION:", 2)
    print(f"파일 개수: {len(files):,}")
    print(f"전체 건수: {total_rows:,}")

    return manifest, file_paths


# ==========================================
# 5. 원격 파일 무결성 검증
# ==========================================

def verify_bronze_files(
    spark,
    manifest,
    file_paths
):

    verified_rows = (
        spark.read
        .format("binaryFile")
        .load(file_paths)
        .select(
            F.regexp_extract(
                "path",
                r"([^/]+)$",
                1
            ).alias("file"),

            F.col("length").alias(
                "size_bytes"
            ),

            F.sha2(
                F.col("content"),
                256
            ).alias("sha256")
        )
        .collect()
    )

    actual = {
        row["file"]: row.asDict()
        for row in verified_rows
    }

    if len(verified_rows) != manifest["file_count"]:

        raise RuntimeError(
            "실제 원격 파일 개수 불일치"
        )

    if len(actual) != len(verified_rows):

        raise RuntimeError(
            "원격 파일명 중복"
        )

    for item in manifest["files"]:

        remote = actual.get(item["file"])

        if remote is None:

            raise RuntimeError(
                f"원격 파일 누락: {item['file']}"
            )

        if (
            remote["size_bytes"]
                != item["size_bytes"]
            or remote["sha256"]
                != item["sha256"]
        ):

            raise RuntimeError(
                f"원격 파일 무결성 오류: "
                f"{item['file']}"
            )

        print(
            f"[VERIFIED] {item['file']} | "
            "SIZE 및 SHA-256 일치"
        )


# ==========================================
# 6. Manifest 기반 Bronze 데이터 읽기
# ==========================================

def read_bronze_events(spark, run_id):

    manifest, file_paths = load_manifest(
        spark,
        run_id
    )

    verify_bronze_files(
        spark,
        manifest,
        file_paths
    )

    # Manifest 등록 파일만 조회
    page_df = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .json(file_paths)
        .withColumn(
            "_source_file",
            F.regexp_extract(
                F.input_file_name(),
                r"([^/]+)$",
                1
            )
        )
    )

    # 페이지별 원천 레코드 검증
    actual_pages = (
        page_df.select(
            "_source_file",

            F.size(
                "culturalEventInfo.row"
            ).alias("rows"),

            F.col(
                "culturalEventInfo.list_total_count"
            ).alias("total")
        )
        .collect()
    )

    expected_pages = {
        item["file"]: item["rows"]
        for item in manifest["files"]
    }

    if len(actual_pages) != len(expected_pages):

        raise RuntimeError(
            "JSON 페이지 개수 불일치"
        )

    seen = set()

    for page in actual_pages:

        name = page["_source_file"]

        if (
            name in seen
            or name not in expected_pages
            or page["rows"] != expected_pages[name]
            or page["total"] != manifest["total_rows"]
        ):

            raise RuntimeError(
                f"JSON 페이지 검증 실패: {name}"
            )

        seen.add(name)

    # 중첩 JSON을 행사 단위 레코드로 변환
    events_df = (
        page_df.select(
            F.explode(
                "culturalEventInfo.row"
            ).alias("event")
        )
        .select("event.*")
    )

    actual_count = events_df.count()

    if actual_count != manifest["total_rows"]:

        raise RuntimeError(
            "Bronze 레코드 건수 불일치"
        )

    print("\n===== Bronze 데이터 읽기 검증 =====")

    print(
        f"예상 레코드: "
        f"{manifest['total_rows']:,}"
    )

    print(f"실제 레코드: {actual_count:,}")

    print(
        f"원천 컬럼 개수: "
        f"{len(events_df.columns)}"
    )

    return events_df, manifest


# ==========================================
# 7. 메인 프로그램
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow Bronze Manifest Reader"
    )

    parser.add_argument(
        "--run-id",
        required=True,
        help="처리할 원천 수집 배치 ID"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Bronze-Manifest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        events_df, manifest = read_bronze_events(
            spark,
            args.run_id
        )

        print("\n===== 원천 데이터 스키마 =====")

        events_df.printSchema()

        print("\n===== 원천 데이터 샘플 =====")

        events_df.select(
            "TITLE",
            "CODENAME",
            "GUNAME",
            "STRTDATE",
            "END_DATE"
        ).show(5, truncate=False)

        print(
            "\n[SUCCESS] Bronze Manifest Reader 검증 완료"
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
