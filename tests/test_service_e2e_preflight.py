import sys
import json
import subprocess
import requests

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src/rag"))

from mysql_client import transaction
from feature_repository import FeatureRepository


FEATURES = FeatureRepository()

RESULTS = {}


def check(name, condition, detail=None):

    assert condition, (name, detail)

    RESULTS[name] = {
        "status": "PASS",
        "detail": detail
    }

    print(f"[PASS] {name}")

    if detail is not None:
        print(
            json.dumps(
                detail,
                ensure_ascii=False,
                default=str
            )
        )


def scalar(sql):

    rows = FEATURES.execute(sql)

    assert len(rows) == 1
    assert len(rows[0]) == 1

    return next(iter(rows[0].values()))


def main():

    # TC01: 핵심 Docker 인프라 상태

    required = {
        "cultureflow-minio",
        "cultureflow-iceberg-rest",
        "cultureflow-spark",
        "cultureflow-trino",
        "cultureflow-mysql",
        "cultureflow-kafka",
        "cultureflow-debezium",
        "cultureflow-qdrant",
        "cultureflow-ollama",
        "cultureflow-mysql-proxy",
        "cultureflow-airflow-scheduler"
    }

    output = subprocess.check_output(
        [
            "docker", "ps",
            "--format", "{{.Names}}"
        ],
        text=True
    )

    running = set(output.splitlines())

    check(
        "TC01 Core infrastructure",
        required <= running,
        {
            "required": len(required),
            "missing": sorted(
                required - running
            )
        }
    )

    # TC02: Trino 연결

    check(
        "TC02 Trino connection",
        scalar("SELECT 1") == 1
    )

    # TC03: MySQL 연결

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT 1 AS connected"
            )

            row = cursor.fetchone()

    check(
        "TC03 MySQL connection",
        row["connected"] == 1
    )

    # TC04: Silver 행사 데이터

    silver_count = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.silver.events
        """
    )

    check(
        "TC04 Silver event availability",
        silver_count > 0,
        {"rows": silver_count}
    )

    # TC05: Silver 행사 키 정합성

    duplicate_count = scalar(
        """
        SELECT COUNT(*) - COUNT(DISTINCT event_key)
        FROM cultureflow.silver.events
        """
    )

    check(
        "TC05 Silver event uniqueness",
        duplicate_count == 0,
        {"duplicates": duplicate_count}
    )

    # TC06: Gold 추천 행사 데이터

    gold_count = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.gold.event_recommendation
        """
    )

    check(
        "TC06 Gold event availability",
        gold_count > 0,
        {"rows": gold_count}
    )

    # TC07: Gold 추천 행사 키 정합성

    gold_duplicates = scalar(
        """
        SELECT COUNT(*) - COUNT(DISTINCT event_key)
        FROM cultureflow.gold.event_recommendation
        """
    )

    check(
        "TC07 Gold event uniqueness",
        gold_duplicates == 0,
        {"duplicates": gold_duplicates}
    )

    # TC08: Gold 기준 날짜 및 배치 버전

    versions = FEATURES.execute(
        """
        SELECT
            as_of_date,
            gold_run_id,
            COUNT(*) AS cnt
        FROM cultureflow.gold.event_recommendation
        GROUP BY
            as_of_date,
            gold_run_id
        """
    )

    check(
        "TC08 Gold batch consistency",
        len(versions) == 1,
        versions
    )

    # TC09: Qdrant 연결

    qdrant_url = (
        "http://127.0.0.1:16333"
    )

    response = requests.get(
        qdrant_url + "/collections",
        timeout=10
    )

    response.raise_for_status()

    collections = {
        row["name"]
        for row in response.json()[
            "result"
        ]["collections"]
    }

    collection = "cultureflow_events_v1"

    check(
        "TC09 Qdrant collection",
        collection in collections
    )

    # TC10: Qdrant 벡터 스키마

    response = requests.get(
        qdrant_url
        + "/collections/"
        + collection,
        timeout=10
    )

    response.raise_for_status()

    metadata = response.json()["result"]

    vectors = metadata[
        "config"
    ]["params"]["vectors"]

    check(
        "TC10 Vector schema",
        vectors["size"] == 1024
        and vectors["distance"].lower()
            == "cosine",
        vectors
    )

    # TC11: Gold / Qdrant 건수 비교

    response = requests.post(
        qdrant_url
        + "/collections/"
        + collection
        + "/points/count",
        json={"exact": True},
        timeout=10
    )

    response.raise_for_status()

    vector_count = response.json()[
        "result"
    ]["count"]

    check(
        "TC11 Gold vector count",
        vector_count == gold_count,
        {
            "gold": gold_count,
            "qdrant": vector_count
        }
    )

    # TC12: Gold / Qdrant 키와 버전 전수 대조

    gold_rows = FEATURES.execute(
        """
        SELECT
            event_key,
            gold_run_id,
            source_hash
        FROM cultureflow.gold.event_recommendation
        """
    )

    expected = {
        row["event_key"]: (
            row["gold_run_id"],
            row["source_hash"]
        )
        for row in gold_rows
    }

    actual = {}

    offset = None

    while True:

        payload = {
            "limit": 100,
            "with_payload": [
                "event_key",
                "gold_run_id",
                "source_hash"
            ],
            "with_vector": False
        }

        if offset is not None:

            payload["offset"] = offset

        response = requests.post(
            qdrant_url
            + "/collections/"
            + collection
            + "/points/scroll",
            json=payload,
            timeout=30
        )

        response.raise_for_status()

        result = response.json()["result"]

        for point in result["points"]:

            data = point["payload"]

            key = data["event_key"]

            assert key not in actual

            actual[key] = (
                data["gold_run_id"],
                data["source_hash"]
            )

        offset = result.get(
            "next_page_offset"
        )

        if offset is None:
            break

    missing = set(expected) - set(actual)

    unexpected = set(actual) - set(expected)

    mismatched = {
        key
        for key in set(expected) & set(actual)
        if expected[key] != actual[key]
    }

    check(
        "TC12 Gold vector reconciliation",
        not missing
        and not unexpected
        and not mismatched,
        {
            "missing": len(missing),
            "unexpected": len(unexpected),
            "mismatched": len(mismatched)
        }
    )

    # TC13: Ollama 모델 버전

    response = requests.get(
        "http://127.0.0.1:11435/api/tags",
        timeout=10
    )

    response.raise_for_status()

    models = {
        row["name"]: row["digest"]
        for row in response.json()["models"]
    }

    expected_models = {
        "bge-m3:latest":
            "7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab",

        "qwen2.5:1.5b":
            "65ec06548149b04c096a120e4a6da9d4017ea809c91734ea5631e89f96ddc57b"
    }

    check(
        "TC13 Ollama model versions",
        all(
            models.get(name) == digest
            for name, digest
            in expected_models.items()
        ),
        {
            name: models.get(name)
            for name in expected_models
        }
    )

    # TC14: Bronze / Silver CDC Offset 대조

    cdc_mismatches = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.silver.cdc_change_history s
        LEFT JOIN cultureflow.bronze.cdc_events b
            ON s.topic = b.topic
           AND s.kafka_partition = b.kafka_partition
           AND s.kafka_offset = b.kafka_offset
        WHERE b.kafka_offset IS NULL
        """
    )

    check(
        "TC14 CDC history lineage",
        cdc_mismatches == 0,
        {"missing_bronze_events": cdc_mismatches}
    )

    # TC15: 삭제 사용자 개인화 피처 제외

    stale_preferences = scalar(
        """
        SELECT COUNT(*)
        FROM cultureflow.gold.user_preferences p
        LEFT JOIN cultureflow.silver.app_users u
            ON p.user_id = u.user_id
        WHERE u.user_id IS NULL
           OR u.is_deleted
           OR NOT u.is_active
        """
    )

    check(
        "TC15 Active personalization features",
        stale_preferences == 0,
        {"stale_preferences": stale_preferences}
    )

    # TC16: 이전 피드백 루프 검증 결과

    report_path = (
        ROOT
        / "docs/profiling/feedback_loop_final_report.json"
    )

    report = json.loads(
        report_path.read_text(
            encoding="utf-8"
        )
    )

    check(
        "TC16 Feedback loop evidence",
        report["status"] == "PASS"
        and report["failed"] == 0
        and all(
            report["cleanup_status"].values()
        )
    )

    summary = {
        "task": "TASK-046-01",
        "status": "PASS",
        "test_cases": len(RESULTS),
        "passed": len(RESULTS),
        "failed": 0,
        "results": RESULTS,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    output = (
        ROOT
        / "docs/profiling/service_e2e_preflight_report.json"
    )

    output.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    print("\n===== SERVICE E2E PREFLIGHT SUMMARY =====")

    print("TEST_CASES:", len(RESULTS))
    print("PASSED:", len(RESULTS))
    print("FAILED: 0")

    print("SILVER_EVENTS:", silver_count)
    print("GOLD_EVENTS:", gold_count)
    print("QDRANT_POINTS:", vector_count)

    print("REPORT:", output)

    print("[SUCCESS] Service E2E preflight")


if __name__ == "__main__":

    main()
