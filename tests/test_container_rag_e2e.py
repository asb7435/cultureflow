import sys
import json
import time
import statistics
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "container_rag_e2e_report.json"
)

CONTAINER = "cultureflow-culturelink"

PROBE = r'''
import os
import json
import time
import dataclasses

from datetime import date, datetime
from decimal import Decimal

from rag_chain import RagChain
from feature_repository import FeatureRepository

SCENARIOS = [
    ("RAG01", "서울에서 볼 만한 문화행사 추천해 줘", "GENERAL"),
    ("RAG02", "무료 문화행사 추천해 줘", "FREE"),
    ("RAG03", "종로구에서 볼 만한 문화행사 추천해 줘", "DISTRICT"),
    ("RAG04", "전시 추천해 줘", "EXHIBITION"),
    ("RAG05", "2만원 이하 문화행사 추천해 줘", "BUDGET"),
    ("RAG06", "1900년 1월에 진행된 행사 추천해 줘", "PAST")
]


def serialize(value):

    if isinstance(value, dict):
        return {
            str(k): serialize(v)
            for k, v in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [serialize(v) for v in value]

    if hasattr(value, "model_dump"):
        return serialize(value.model_dump())

    if dataclasses.is_dataclass(value):
        return serialize(dataclasses.asdict(value))

    if isinstance(value, (date, datetime)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    if isinstance(
        value, (str, int, float, bool)
    ) or value is None:
        return value

    if hasattr(value, "value"):
        return serialize(value.value)

    raise TypeError("UNSUPPORTED_RESPONSE_TYPE")


def collect_keys(value):

    result = set()

    if isinstance(value, dict):

        key = value.get("event_key")

        if isinstance(key, str) and key:
            result.add(key)

        for item in value.values():
            result.update(collect_keys(item))

    elif isinstance(value, list):

        for item in value:
            result.update(collect_keys(item))

    return result


def collect_metadata(value):

    result = {}

    fields = {
        "status",
        "retrieval_mode",
        "generation_mode",
        "llm_mode",
        "ranking_mode",
        "response_mode",
        "answer_mode"
    }

    def visit(item):

        if isinstance(item, dict):

            for key, val in item.items():

                if (
                    key in fields
                    and isinstance(val, (str, int, bool))
                ):
                    result.setdefault(key, []).append(val)

                elif isinstance(val, (dict, list)):
                    visit(val)

        elif isinstance(item, list):

            for val in item:
                visit(val)

    visit(value)

    return {
        k: list(dict.fromkeys(v))
        for k, v in result.items()
    }


def read_gold(repository):

    rows = repository.execute(
        """
        SELECT
            event_key,
            title,
            district,
            category,
            price_type,
            min_price,
            max_price,
            is_price_searchable,
            start_date,
            end_date,
            as_of_date,
            gold_run_id
        FROM cultureflow.gold.event_recommendation
        """
    )

    result = {
        row["event_key"]: serialize(row)
        for row in rows
    }

    assert result
    assert len(result) == len(rows)

    return result


def validate_condition(condition, rows):

    if not rows:
        return False

    if condition == "FREE":
        return all(
            row["price_type"] == "FREE"
            for row in rows
        )

    if condition == "DISTRICT":
        return all(
            row["district"] == "종로구"
            for row in rows
        )

    if condition == "EXHIBITION":
        return all(
            "전시" in str(row["category"])
            for row in rows
        )

    if condition == "BUDGET":
        return all(
            row["is_price_searchable"]
            and row["max_price"] is not None
            and float(row["max_price"]) <= 20000
            for row in rows
        )

    return condition == "GENERAL"


assert os.getuid() == 10001

repository = FeatureRepository()
gold = read_gold(repository)

dates = {
    row["as_of_date"]
    for row in gold.values()
}

run_ids = {
    row["gold_run_id"]
    for row in gold.values()
}

assert len(dates) == 1
assert len(run_ids) == 1

as_of_date = next(iter(dates))

chain = RagChain()
results = []

for case_id, question, condition in SCENARIOS:

    started = time.monotonic()

    result = {
        "id": case_id,
        "question": question,
        "condition": condition
    }

    try:

        response = chain.answer(
            question=question,
            user_id=None,
            top_k=3
        )

        payload = serialize(response)

        assert isinstance(payload, dict)

        keys = collect_keys(payload)

        unknown = sorted(keys - set(gold))

        rows = [
            gold[key]
            for key in sorted(keys)
            if key in gold
        ]

        metadata = collect_metadata(payload)

        statuses = metadata.get("status", [])

        expired = [
            row["event_key"]
            for row in rows
            if row["end_date"] < as_of_date
        ]

        generation_values = []

        for name in (
            "generation_mode",
            "llm_mode",
            "response_mode",
            "answer_mode"
        ):
            generation_values.extend(
                metadata.get(name, [])
            )

        llm_verified = (
            "LLM_STRUCTURED" in generation_values
        )

        if condition == "PAST":

            valid = (
                not keys
                and any(
                    status in {
                        "EMPTY",
                        "CLARIFICATION_REQUIRED"
                    }
                    for status in statuses
                )
            )

        else:

            valid = (
                1 <= len(keys) <= 3
                and not unknown
                and not expired
                and validate_condition(condition, rows)
                and "SUCCESS" in statuses
            )

        result.update({
            "status": (
                "PASS" if valid else "REVIEW_REQUIRED"
            ),
            "recommended_count": len(keys),
            "unknown_event_keys": unknown,
            "expired_event_keys": expired,
            "metadata": metadata,
            "response_fields": sorted(payload),
            "llm_structured_verified": llm_verified,
            "recommended_events": [
                {
                    "event_key": row["event_key"],
                    "title": row["title"],
                    "district": row["district"],
                    "category": row["category"],
                    "price_type": row["price_type"],
                    "max_price": row["max_price"]
                }
                for row in rows
            ]
        })

    except Exception as error:

        result.update({
            "status": "FAIL",
            "error_type": type(error).__name__,
            "llm_structured_verified": False
        })

    result["duration_seconds"] = round(
        time.monotonic() - started, 3
    )

    results.append(result)

    print(
        "CASE_RESULT:",
        json.dumps(result, ensure_ascii=False),
        flush=True
    )

final_gold = read_gold(repository)

print(
    "FINAL_RESULT:",
    json.dumps({
        "gold_rows": len(gold),
        "gold_as_of_date": as_of_date,
        "gold_run_id": next(iter(run_ids)),
        "gold_source_unchanged": final_gold == gold,
        "results": results
    }, ensure_ascii=False),
    flush=True
)
'''


def main():

    print("===== CONTAINER RAG E2E =====")

    evidence = json.loads(
        (
            REPORT_DIR /
            "container_e2e_preflight_report.json"
        ).read_text(encoding="utf-8")
    )

    assert evidence["status"] == "PASS"

    print("[PASS] TC01 Preflight evidence")

    before = deployment.inspect_runtime()

    info = deployment.inspect_container(CONTAINER)

    assert info["Id"] == evidence["container_id"]
    assert info["Image"] == evidence["image_id"]

    assert (
        info["State"]["Health"]["Status"]
        == "healthy"
    )

    print("[PASS] TC02 Container identity")

    print("\n===== LIVE RAG SCENARIOS =====")

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", PROBE
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=600
    )

    lines = process.stdout.splitlines()

    final_lines = [
        line for line in lines
        if line.startswith("FINAL_RESULT:")
    ]

    if process.returncode != 0 or not final_lines:

        print("PROCESS_EXIT_CODE:", process.returncode)

        print("RAG_EXECUTION_INCOMPLETE")

        print(
            "STDERR_PRESENT:",
            bool(process.stderr)
        )

        raise SystemExit(1)

    live = json.loads(
        final_lines[-1].split("FINAL_RESULT:", 1)[1]
    )

    results = live["results"]

    for result in results:

        print(
            result["id"],
            "| STATUS:", result["status"],
            "| EVENTS:", result.get("recommended_count", 0),
            "| LLM:", result["llm_structured_verified"],
            "| SECONDS:", result["duration_seconds"],
            "| ERROR:", result.get("error_type", "")
        )

        print(
            "  METADATA:",
            json.dumps(
                result.get("metadata", {}),
                ensure_ascii=False
            )
        )

        print(
            "  RESPONSE_FIELDS:",
            result.get("response_fields", [])
        )

        for event in result.get("recommended_events", []):

            print(
                "  EVENT:",
                event["title"],
                "|", event["district"],
                "|", event["category"],
                "|", event["price_type"],
                "| MAX_PRICE:", event["max_price"]
            )

    after = deployment.inspect_runtime()

    current = deployment.inspect_container(CONTAINER)

    successful = [
        row for row in results
        if row["status"] == "PASS"
    ]

    llm_success = [
        row for row in successful
        if row["llm_structured_verified"]
    ]

    durations = [
        row["duration_seconds"]
        for row in results
    ]

    checks = {
        "six_scenarios_executed": len(results) == 6,
        "all_scenarios_passed": len(successful) == 6,
        "llm_inference_verified": len(llm_success) >= 1,
        "gold_source_unchanged": live["gold_source_unchanged"],
        "infrastructure_unchanged": before == after,
        "container_stable": (
            current["State"]["Running"]
            and not current["State"]["OOMKilled"]
            and current["RestartCount"] == info["RestartCount"]
            and current["State"]["Health"]["Status"] == "healthy"
        )
    }

    print("\n===== INTEGRITY CHECKS =====")

    for name, value in checks.items():

        print(
            "[PASS]" if value else "[FAIL]",
            name
        )

    status = (
        "PASS"
        if all(checks.values())
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-052-06-B",
        "status": status,
        "scope": "LIVE_CONTAINER_RAG",
        "container_id": current["Id"],
        "image_id": current["Image"],
        "scenario_count": len(results),
        "scenarios_passed": len(successful),
        "llm_structured_count": len(llm_success),
        "gold_rows": live["gold_rows"],
        "gold_as_of_date": live["gold_as_of_date"],
        "gold_run_id": live["gold_run_id"],
        "checks": checks,
        "results": results,
        "mean_response_seconds": round(
            statistics.mean(durations), 3
        ),
        "max_response_seconds": max(durations),
        "container_oom_killed": current["State"]["OOMKilled"],
        "container_restart_count": current["RestartCount"],
        "image_rebuilt": False,
        "browser_ui_verified": False,
        "authenticated_user_verified": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    temporary = REPORT.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(report, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    temporary.replace(REPORT)

    print("\n===== CONTAINER RAG E2E SUMMARY =====")

    print("STATUS:", status)
    print("SCENARIOS:", len(results))
    print("SCENARIOS_PASSED:", len(successful))
    print("LLM_STRUCTURED_COUNT:", len(llm_success))
    print("GOLD_ROWS:", live["gold_rows"])
    print("GOLD_AS_OF_DATE:", live["gold_as_of_date"])

    print(
        "MEAN_RESPONSE_SECONDS:",
        report["mean_response_seconds"]
    )

    print(
        "MAX_RESPONSE_SECONDS:",
        report["max_response_seconds"]
    )

    print("OOM_KILLED:", current["State"]["OOMKilled"])
    print("RESTART_COUNT:", current["RestartCount"])
    print("IMAGE_REBUILT: False")
    print("REPORT:", REPORT)

    if status != "PASS":
        raise SystemExit("RAG_E2E_REVIEW_REQUIRED")

    print("[SUCCESS] TASK-052-06-B")


if __name__ == "__main__":
    main()
