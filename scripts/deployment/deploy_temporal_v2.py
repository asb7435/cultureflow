import sys
import json
import time
import hashlib
import tempfile
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "scripts/deployment"))

import deploy_culturelink as deployment
import test_container_e2e_preflight as preflight
import test_container_rag_e2e as rag_test

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR
    / "temporal_v2_deployment_report.json"
)

PREFLIGHT_REPORT = (
    REPORT_DIR
    / "temporal_v2_container_preflight_report.json"
)

RAG_REPORT = (
    REPORT_DIR
    / "container_rag_e2e_report.json"
)

CONTAINER = "cultureflow-culturelink"

IMAGE = "cultureflow/culturelink:1.0.0"

MIB = 1024 ** 2


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def save_json(path, data):

    temporary = path.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            "COMMAND_FAILED"
        )

    return result.stdout.strip()


def other_services(inventory):

    return {
        name: state
        for name, state in inventory.items()
        if name != "culturelink"
    }


def verify_updated_sources():

    filenames = [
        "query_parser.py",
        "temporal_parser.py",
        "search_filters.py",
        "trino_retriever.py",
        "rag_chain.py"
    ]

    code = """
import json
import hashlib

from pathlib import Path

files = __FILES__

root = Path("/app/src/rag")

result = {
    name: hashlib.sha256(
        (root / name).read_bytes()
    ).hexdigest()
    for name in files
}

print(json.dumps(result))
"""

    code = code.replace(
        "__FILES__", repr(filenames)
    )

    output = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code
    )

    remote = json.loads(
        output.splitlines()[-1]
    )

    local = {
        name: hashlib.sha256(
            (
                ROOT / "src/rag" / name
            ).read_bytes()
        ).hexdigest()
        for name in filenames
    }

    assert remote == local

    return {
        "verified_files": filenames,
        "source_mismatches": 0,
        "checksums": local
    }


def verify_temporal_runtime():

    code = r'''
import json

from datetime import date
from unittest.mock import Mock

from query_parser import (
    QueryParser,
    QueryParseError
)

from rag_chain import RagChain

parser = QueryParser()

today = date(2026, 11, 30)

valid_cases = [
    (
        "이번 달 전시 추천",
        "2026-11-30",
        "2026-11-30"
    ),
    (
        "다음 달 전시 추천",
        "2026-12-01",
        "2026-12-31"
    ),
    (
        "2026년 12월 문화행사",
        "2026-12-01",
        "2026-12-31"
    ),
    (
        "2026년 12월 25일 전시",
        "2026-12-25",
        "2026-12-25"
    ),
    (
        "2026년 12월 1일부터 12월 10일까지",
        "2026-12-01",
        "2026-12-10"
    ),
    (
        "2026년 12월 31일부터 2027년 1월 2일까지",
        "2026-12-31",
        "2027-01-02"
    )
]

checks = []

for query, expected_start, expected_end in valid_cases:

    parsed = parser.parse(
        query,
        today=today
    )

    assert (
        parsed.filters.start_date.isoformat()
        == expected_start
    )

    assert (
        parsed.filters.end_date.isoformat()
        == expected_end
    )

    assert not parsed.warnings

    checks.append({
        "query": query,
        "status": "PASS",
        "start_date": expected_start,
        "end_date": expected_end
    })


invalid_cases = [
    (
        "1900년 1월 문화행사 추천",
        "PAST_DATE_RANGE"
    ),
    (
        "2020년 5월 문화행사 추천",
        "PAST_DATE_RANGE"
    ),
    (
        "어제 문화행사 추천",
        "PAST_DATE_RANGE"
    ),
    (
        "2026년 2월 30일 행사",
        "INVALID_EXPLICIT_DATE"
    ),
    (
        "2026-12-20~2026-12-10 행사",
        "REVERSED_DATE_RANGE"
    ),
    (
        "금요일 전시 추천",
        "UNSUPPORTED_DATE_EXPRESSION"
    )
]

for query, expected_error in invalid_cases:

    try:

        parser.parse(
            query,
            today=today
        )

    except QueryParseError as error:

        assert str(error) == expected_error

    else:

        raise AssertionError(
            "EXPECTED_TEMPORAL_ERROR"
        )

    checks.append({
        "query": query,
        "status": "PASS",
        "error_code": expected_error
    })


ranker = Mock()

ranker.recommend.side_effect = AssertionError(
    "RETRIEVAL_MUST_NOT_RUN"
)

chain = RagChain(ranker=ranker)

for query, _ in invalid_cases:

    response = chain.answer(
        question=query,
        user_id=None,
        top_k=3
    )

    assert (
        response["status"]
        == "CLARIFICATION_REQUIRED"
    )

    assert not response.get("sources")

ranker.recommend.assert_not_called()

print(json.dumps({
    "parser_checks": checks,
    "parser_passed": len(checks),
    "fail_closed_checks": len(invalid_cases),
    "retrieval_called": False
}, ensure_ascii=False))
'''

    output = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code,
        timeout=120
    )

    result = json.loads(
        output.splitlines()[-1]
    )

    assert result["parser_passed"] == 12

    assert result["fail_closed_checks"] == 6

    assert result["retrieval_called"] is False

    return result


def verify_module_inventory():

    result = preflight.container_probe()

    assert result["uid"] == 10001

    assert result["gid"] == 10001

    modules = result["modules"]

    assert {
        item["module"]
        for item in modules
    } == set(preflight.TARGET_MODULES)

    for item in modules:

        assert item["status"] == "PASS"

        source = (
            ROOT
            / "src/rag"
            / (item["module"] + ".py")
        )

        digest = hashlib.sha256(
            source.read_bytes()
        ).hexdigest()

        assert digest == item["sha256"]

    return len(modules)


def run_rag_regression(evidence):

    # Reuse the existing RAG regression suite.
    # Supply the newly verified container identity
    # without overwriting the original preflight report.

    original_directory = rag_test.REPORT_DIR

    try:

        with tempfile.TemporaryDirectory() as directory:

            temporary = Path(directory)

            save_json(
                temporary
                / "container_e2e_preflight_report.json",
                evidence
            )

            rag_test.REPORT_DIR = temporary

            rag_test.main()

    finally:

        rag_test.REPORT_DIR = original_directory

    result = read_json(RAG_REPORT)

    assert result["status"] == "PASS"

    assert result["scenario_count"] == 6

    assert result["scenarios_passed"] == 6

    assert result["llm_structured_count"] >= 1

    assert (
        result["container_id"]
        == evidence["container_id"]
    )

    historical = next(
        item for item in result["results"]
        if item["id"] == "RAG06"
    )

    assert historical["status"] == "PASS"

    assert historical["recommended_count"] == 0

    assert not historical[
        "llm_structured_verified"
    ]

    return result


def verify_live_future_date():

    code = r'''
import json

from datetime import date, timedelta
from zoneinfo import ZoneInfo
from datetime import datetime

from rag_chain import RagChain
from feature_repository import FeatureRepository

repository = FeatureRepository()

today = datetime.now(
    ZoneInfo("Asia/Seoul")
).date()

target = today + timedelta(days=7)

question = (
    f"{target.year}년 "
    f"{target.month}월 "
    f"{target.day}일 문화행사 추천해 줘"
)

rows = repository.execute(
    """
    SELECT
        event_key,
        CAST(start_date AS VARCHAR) AS start_date,
        CAST(end_date AS VARCHAR) AS end_date
    FROM cultureflow.gold.event_recommendation
    WHERE start_date <= ?
      AND end_date >= ?
    """,
    [target, target]
)

eligible = {
    row["event_key"]: row
    for row in rows
}

response = RagChain().answer(
    question=question,
    user_id=None,
    top_k=3
)

filters = response["filters"]

assert filters["start_date"] == target.isoformat()

assert filters["end_date"] == target.isoformat()

keys = [
    row["event_key"]
    for row in response.get("sources", [])
]

if eligible:

    assert response["status"] == "SUCCESS"

    assert 1 <= len(keys) <= 3

    assert len(keys) == len(set(keys))

    assert set(keys) <= set(eligible)

else:

    assert response["status"] == "EMPTY"

    assert not keys

print(json.dumps({
    "target_date": target.isoformat(),
    "eligible_events": len(eligible),
    "recommended_events": len(keys),
    "response_status": response["status"],
    "generation_mode": response.get("generation_mode"),
    "date_filter_verified": True
}, ensure_ascii=False))
'''

    output = run(
        "docker", "exec",
        CONTAINER,
        "python", "-c", code,
        timeout=180
    )

    result = json.loads(
        output.splitlines()[-1]
    )

    assert result["date_filter_verified"]

    return result


def main():

    started = time.monotonic()

    print("===== TEMPORAL V2 DEPLOYMENT =====")

    report = {
        "task": "TASK-052-06-B-03",
        "status": "RUNNING",
        "started_at": timestamp(),
        "completed_checks": [],
        "automatic_rollback": False
    }

    save_json(REPORT, report)

    def passed(number, message):

        report["completed_checks"].append(
            f"TC{number:02d}"
        )

        save_json(REPORT, report)

        print(
            f"[PASS] TC{number:02d}",
            message,
            flush=True
        )

    try:

        temporal = read_json(
            REPORT_DIR
            / "temporal_parser_v2_report.json"
        )

        assert temporal["status"] == "PASS"

        assert temporal["test_cases"] == 42

        assert temporal["passed"] == 42

        passed(
            1,
            "Temporal V2 host validation evidence"
        )

        before = deployment.inspect_runtime()

        assert len(before) == 19

        old = deployment.inspect_container(
            CONTAINER
        )

        assert old["State"]["Running"]

        assert not old["State"]["OOMKilled"]

        assert (
            old["State"]["Health"]["Status"]
            == "healthy"
        )

        backup_dir = (
            ROOT / "data/backups/service"
            / datetime.now().strftime(
                "temporal_v2_deploy_%Y%m%d_%H%M%S_%f"
            )
        )

        backup_dir.mkdir(parents=True)

        save_json(
            backup_dir / "runtime_before.json",
            before
        )

        if RAG_REPORT.exists():

            save_json(
                backup_dir / "rag_e2e_previous.json",
                read_json(RAG_REPORT)
            )

        suffix = old["Image"].split(":")[-1][:12]

        rollback_image = (
            "cultureflow/culturelink:rollback-"
            + suffix
        )

        run(
            "docker", "image", "tag",
            old["Image"],
            rollback_image
        )

        report.update({
            "old_image_id": old["Image"],
            "old_container_id": old["Id"],
            "rollback_image": rollback_image,
            "backup_directory": str(backup_dir)
        })

        passed(
            2,
            "Previous image and runtime baseline preserved"
        )

        assert (
            deployment.host_available_memory()
            >= 2048
        )

        passed(
            3,
            "Host resource readiness"
        )

        image, build_seconds = (
            deployment.build_image()
        )

        report.update({
            "new_image_id": image["Id"],
            "image_size_mib": round(
                image["Size"] / MIB, 2
            ),
            "build_duration_seconds": build_seconds
        })

        passed(
            4,
            "Updated Docker image built"
        )

        files = deployment.verify_image_files()

        expected = {}

        manifest = (
            ROOT
            / "docker/culturelink/requirements.txt"
        )

        for line in manifest.read_text(
            encoding="utf-8"
        ).splitlines():

            if (
                "==" in line
                and not line.lstrip().startswith("#")
            ):

                name, version = line.split("==", 1)

                expected[name.lower()] = version

        assert files["packages"] == expected

        deployment.verify_image_environment(image)

        passed(
            5,
            "Image dependencies and security regression"
        )

        deployment.compose(
            "up",
            "-d",
            "--no-deps",
            "--no-build",
            "--pull", "never",
            "--force-recreate",
            "culturelink",
            timeout=120
        )

        info = deployment.wait_healthy()

        assert info["Image"] == image["Id"]

        assert info["Id"] != old["Id"]

        report["new_container_id"] = info["Id"]

        passed(
            6,
            "CultureLink container replaced"
        )

        deployment.verify_runtime(info)

        http = deployment.verify_http()

        report["http_validation"] = http

        passed(
            7,
            "Runtime and HTTP health regression"
        )

        report["source_validation"] = (
            verify_updated_sources()
        )

        passed(
            8,
            "Temporal V2 source reconciliation"
        )

        backends = (
            deployment.verify_backend_connections()
        )

        assert len(backends) == 4

        report["backend_connections"] = backends

        module_count = verify_module_inventory()

        passed(
            9,
            "Backend and application import regression"
        )

        temporal_runtime = (
            verify_temporal_runtime()
        )

        report["temporal_runtime"] = (
            temporal_runtime
        )

        print(
            "CONTAINER_DATE_CHECKS:",
            temporal_runtime["parser_passed"]
        )

        print(
            "FAIL_CLOSED_CHECKS:",
            temporal_runtime["fail_closed_checks"]
        )

        passed(
            10,
            "Container temporal validation"
        )

        evidence = {
            "task": "TASK-052-06-B-03",
            "status": "PASS",
            "scope": "POST_UPDATE_PREFLIGHT",
            "container_id": info["Id"],
            "image_id": image["Id"],
            "module_import_count": module_count,
            "backend_connections_verified": 4,
            "source_mismatches": 0,
            "checked_at": timestamp()
        }

        save_json(
            PREFLIGHT_REPORT,
            evidence
        )

        print("\n===== LIVE RAG REGRESSION =====")

        rag = run_rag_regression(evidence)

        report["rag_regression"] = {
            "scenarios_passed":
                rag["scenarios_passed"],
            "scenario_count":
                rag["scenario_count"],
            "llm_structured_count":
                rag["llm_structured_count"],
            "mean_response_seconds":
                rag["mean_response_seconds"],
            "max_response_seconds":
                rag["max_response_seconds"]
        }

        passed(
            11,
            "Original six RAG scenarios"
        )

        future = verify_live_future_date()

        report["future_date_validation"] = future

        print(
            "FUTURE_DATE:",
            future["target_date"]
        )

        print(
            "FUTURE_DATE_ELIGIBLE_EVENTS:",
            future["eligible_events"]
        )

        print(
            "FUTURE_DATE_RECOMMENDED_EVENTS:",
            future["recommended_events"]
        )

        passed(
            12,
            "Live Korean date filter validation"
        )

        after = deployment.inspect_runtime()

        assert len(after) == 19

        assert (
            other_services(before)
            == other_services(after)
        )

        current = deployment.inspect_container(
            CONTAINER
        )

        assert current["Id"] == info["Id"]

        assert current["RestartCount"] == 0

        assert not current["State"]["OOMKilled"]

        assert current["State"]["Running"]

        assert (
            current["State"]["Health"]["Status"]
            == "healthy"
        )

        passed(
            13,
            "Existing infrastructure and stability"
        )

        report.update({
            "status": "PASS",
            "test_cases": 13,
            "passed": 13,
            "failed": 0,
            "temporal_defect_resolved": True,
            "image_rebuilt": True,
            "culturelink_recreated": True,
            "other_containers_changed": 0,
            "runtime_services": 19,
            "container_restart_count": 0,
            "container_oom_killed": False,
            "browser_ui_verified": False,
            "gold_date_anomaly_resolved": False,
            "duration_seconds": round(
                time.monotonic() - started, 3
            ),
            "checked_at": timestamp()
        })

        save_json(REPORT, report)

        print("\n===== TEMPORAL V2 DEPLOYMENT SUMMARY =====")

        print("STATUS: PASS")
        print("TEST_CASES: 13")
        print("PASSED: 13")
        print("FAILED: 0")
        print("HOST_TEMPORAL_TESTS: 42/42")
        print("CONTAINER_DATE_CHECKS: 12/12")
        print("FAIL_CLOSED_CHECKS: 6/6")
        print("RAG_SCENARIOS: 6/6")

        print(
            "LLM_STRUCTURED_COUNT:",
            rag["llm_structured_count"]
        )

        print(
            "MEAN_RESPONSE_SECONDS:",
            rag["mean_response_seconds"]
        )

        print(
            "MAX_RESPONSE_SECONDS:",
            rag["max_response_seconds"]
        )

        print("FUTURE_DATE_FILTER: PASS")
        print("HISTORICAL_DATE_GUARD: PASS")
        print("TEMPORAL_DEFECT_RESOLVED: True")
        print("IMAGE_REBUILT: True")
        print("CULTURELINK_RECREATED: True")
        print("OTHER_CONTAINERS_CHANGED: 0")
        print("RUNTIME_SERVICES: 19")
        print("OOM_KILLED: False")
        print("RESTART_COUNT: 0")
        print("GOLD_DATE_ANOMALY_RESOLVED: False")

        print("ROLLBACK_IMAGE:", rollback_image)

        print("REPORT:", REPORT)

        print("[SUCCESS] TASK-052-06-B-03")
        print("[SUCCESS] TASK-052-06-B COMPLETE")

    except BaseException as error:

        report.update({
            "status": "REVIEW_REQUIRED",
            "passed": len(
                report["completed_checks"]
            ),
            "error_type": type(error).__name__,
            "failure_at": timestamp()
        })

        save_json(REPORT, report)

        print("\n===== DEPLOYMENT REVIEW REQUIRED =====")

        print(
            "COMPLETED_CHECKS:",
            report["completed_checks"]
        )

        print(
            "ERROR_TYPE:",
            type(error).__name__
        )

        print("AUTOMATIC_ROLLBACK: False")
        print("REPORT:", REPORT)

        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
