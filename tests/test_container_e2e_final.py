import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "scripts/deployment"))

import deploy_culturelink as deployment
import test_container_e2e_preflight as preflight
import test_feedback_cdc_diagnostics as diagnostics

REPORT_DIR = ROOT / "docs/profiling"

REPORT = REPORT_DIR / "container_e2e_final_report.json"

CONTAINER = "cultureflow-culturelink"

EVIDENCE_FILES = {
    "preflight": "container_e2e_preflight_report.json",
    "temporal": "temporal_parser_v2_report.json",
    "deployment": "temporal_v2_deployment_report.json",
    "rag": "container_rag_e2e_report.json",
    "auth": "container_auth_e2e_report.json",
    "chat": "container_chat_favorite_e2e_report.json",
    "feedback": "container_feedback_e2e_report.json",
    "resume": "feedback_resume_report.json"
}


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
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def execute_probe(code):

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", code
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180
    )

    assert process.returncode == 0, (
        "CONTAINER_PROBE_FAILED"
    )

    lines = [
        line for line in process.stdout.splitlines()
        if line.startswith("FINAL_RESULT:")
    ]

    assert lines, "PROBE_RESULT_MISSING"

    return json.loads(
        lines[-1].split("FINAL_RESULT:", 1)[1]
    )


def load_evidence():

    evidence = {}
    checksums = {}

    for name, filename in EVIDENCE_FILES.items():

        path = REPORT_DIR / filename

        assert path.is_file(), filename

        evidence[name] = read_json(path)

        checksums[filename] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

    return evidence, checksums


def verify_gold_vector():

    code = r'''
import os
import json
import requests

from feature_repository import FeatureRepository

repository = FeatureRepository()

def gold_snapshot():

    rows = repository.execute(
        """
        SELECT
            event_key,
            source_hash,
            gold_run_id,
            CAST(as_of_date AS VARCHAR) AS as_of_date
        FROM cultureflow.gold.event_recommendation
        """
    )

    assert rows

    snapshot = {
        row["event_key"]: row
        for row in rows
    }

    assert len(snapshot) == len(rows)

    return snapshot


gold = gold_snapshot()

run_ids = {
    row["gold_run_id"]
    for row in gold.values()
}

dates = {
    row["as_of_date"]
    for row in gold.values()
}

assert len(run_ids) == 1
assert len(dates) == 1

base_url = os.environ["CULTUREFLOW_QDRANT_URL"].rstrip("/")

collection = "cultureflow_events_v1"

url = (
    base_url + "/collections/" + collection
)

response = requests.get(url, timeout=15)
response.raise_for_status()

collection_info = response.json()["result"]

assert collection_info["status"] == "green"

points = []
offset = None

while True:

    body = {
        "limit": 100,
        "with_payload": True,
        "with_vector": False
    }

    if offset is not None:
        body["offset"] = offset

    response = requests.post(
        url + "/points/scroll",
        json=body,
        timeout=30
    )

    response.raise_for_status()

    result = response.json()["result"]

    points.extend(result["points"])

    offset = result.get("next_page_offset")

    if offset is None:
        break

vector = {
    point["payload"]["event_key"]: point["payload"]
    for point in points
}

assert len(vector) == len(points)

missing = set(gold) - set(vector)
additional = set(vector) - set(gold)

assert not missing
assert not additional

hash_mismatches = []
run_mismatches = []
date_mismatches = []

for key, row in gold.items():

    payload = vector[key]

    if payload.get("source_hash") != row["source_hash"]:
        hash_mismatches.append(key)

    if payload.get("gold_run_id") != row["gold_run_id"]:
        run_mismatches.append(key)

    if payload.get("as_of_date") != row["as_of_date"]:
        date_mismatches.append(key)

assert not hash_mismatches
assert not run_mismatches
assert not date_mismatches

assert gold_snapshot() == gold, (
    "GOLD_CHANGED_DURING_VALIDATION"
)

print(
    "FINAL_RESULT:",
    json.dumps({
        "gold_rows": len(gold),
        "qdrant_points": len(points),
        "matched_event_keys": len(set(gold) & set(vector)),
        "missing_vectors": len(missing),
        "additional_vectors": len(additional),
        "source_hash_mismatches": len(hash_mismatches),
        "gold_run_id_mismatches": len(run_mismatches),
        "as_of_date_mismatches": len(date_mismatches),
        "gold_run_id": next(iter(run_ids)),
        "as_of_date": next(iter(dates)),
        "collection_status": collection_info["status"]
    }, ensure_ascii=False),
    flush=True
)
'''

    return execute_probe(code)


def verify_temporal_guard():

    code = r'''
import json

from rag_chain import RagChain

chain = RagChain()

cases = [
    "1900년 1월 문화행사 추천해 줘",
    "2020년 5월 문화행사 추천해 줘",
    "어제 문화행사 추천해 줘",
    "2026년 2월 30일 문화행사 추천해 줘"
]

results = []

for question in cases:

    response = chain.answer(
        question=question,
        user_id=None,
        top_k=3
    )

    assert response["status"] == "CLARIFICATION_REQUIRED"

    assert not response.get("sources")

    assert response["generation_mode"] == "NOT_REQUIRED"

    results.append({
        "question": question,
        "status": response["status"],
        "error_code": response.get("error_code"),
        "recommended_count": len(
            response.get("sources", [])
        ),
        "generation_mode": response["generation_mode"]
    })

print(
    "FINAL_RESULT:",
    json.dumps({
        "checked": len(results),
        "passed": len(results),
        "results": results
    }, ensure_ascii=False),
    flush=True
)
'''

    return execute_probe(code)


def verify_source_inventory():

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

        local = (
            ROOT / "src/rag"
            / (item["module"] + ".py")
        )

        digest = hashlib.sha256(
            local.read_bytes()
        ).hexdigest()

        assert digest == item["sha256"]

    temporal = execute_probe(
        '''
import json
import hashlib
import temporal_parser

from pathlib import Path

print("FINAL_RESULT:", json.dumps({
    "sha256": hashlib.sha256(
        Path(temporal_parser.__file__).read_bytes()
    ).hexdigest()
}))
'''
    )

    expected = hashlib.sha256(
        (
            ROOT / "src/rag/temporal_parser.py"
        ).read_bytes()
    ).hexdigest()

    assert temporal["sha256"] == expected

    return {
        "verified_modules": len(modules) + 1,
        "source_mismatches": 0,
        "runtime_uid": result["uid"]
    }


def main():

    started = time.monotonic()

    print("===== CONTAINER E2E FINAL VALIDATION =====")

    evidence, checksums = load_evidence()

    before = deployment.inspect_runtime()

    initial = deployment.inspect_container(
        CONTAINER
    )

    results = []

    report = {
        "task": "TASK-052-06-F",
        "status": "RUNNING",
        "scope": "EVIDENCE_AGGREGATION_AND_LIVE_VALIDATION",
        "evidence_checksums": checksums,
        "results": results,
        "started_at": timestamp()
    }

    save_json(REPORT, report)

    def test(number, name, function, scope):

        label = f"TC{number:02d}"

        try:

            details = function()

            row = {
                "id": label,
                "name": name,
                "scope": scope,
                "status": "PASS",
                "details": details or {}
            }

        except Exception as error:

            row = {
                "id": label,
                "name": name,
                "scope": scope,
                "status": "FAIL",
                "error_type": type(error).__name__
            }

            if isinstance(error, AssertionError):

                message = str(error)

                if message.isidentifier():
                    row["error_code"] = message

        results.append(row)

        save_json(REPORT, report)

        print(
            f'[{row["status"]}]',
            label,
            name,
            "|",
            json.dumps(
                row.get("details", {
                    "error_type": row.get("error_type"),
                    "error_code": row.get("error_code")
                }),
                ensure_ascii=False,
                default=str
            ),
            flush=True
        )

        return row["status"] == "PASS"

    def verify_preflight():

        item = evidence["preflight"]

        assert item["status"] == "PASS"
        assert item["passed"] == 12
        assert item["module_import_count"] == 22
        assert not item["source_mismatches"]

        return {
            "historical_checks": "12/12"
        }

    def verify_temporal():

        item = evidence["temporal"]

        assert item["status"] == "PASS"
        assert item["passed"] == 42
        assert item["failed"] == 0

        return {
            "host_temporal_checks": "42/42"
        }

    def verify_deployment():

        item = evidence["deployment"]

        assert item["status"] == "PASS"
        assert item["passed"] == 13

        assert item["temporal_defect_resolved"]

        assert item["other_containers_changed"] == 0

        return {
            "deployment_checks": "13/13",
            "temporal_defect_resolved": True
        }

    def verify_rag():

        item = evidence["rag"]

        assert item["status"] == "PASS"

        assert item["scenarios_passed"] == 6

        assert item["llm_structured_count"] == 5

        assert item["container_id"] == initial["Id"]

        historical = next(
            row for row in item["results"]
            if row["id"] == "RAG06"
        )

        assert historical["recommended_count"] == 0

        return {
            "rag_scenarios": "6/6",
            "llm_structured_responses": 5,
            "historical_recommendations": 0,
            "mean_response_seconds":
                item["mean_response_seconds"]
        }

    def verify_auth():

        item = evidence["auth"]

        assert item["status"] == "PASS"

        assert item["passed"] == 12

        assert item["test_data_cleanup_verified"]

        assert item["container_id"] == initial["Id"]

        return {
            "authentication_checks": "12/12"
        }

    def verify_chat():

        item = evidence["chat"]

        assert item["status"] == "PASS"
        assert item["passed"] == 16
        assert item["test_data_cleanup_verified"]
        assert item["container_id"] == initial["Id"]

        return {
            "chat_favorite_checks": "16/16"
        }

    def verify_feedback():

        item = evidence["feedback"]

        assert item["status"] in {
            "PASS",
            "PASS_WITH_LIMITATION"
        }

        assert item["passed"] == 12

        assert item["failed"] == 0

        assert item["feedback_loop_verified"]

        assert item["source_cleanup_verified"]

        assert item["downstream_cleanup_verified"]

        assert item["container_id"] == initial["Id"]

        return {
            "feedback_checks": "12/12",
            "status": item["status"],
            "full_original_lifecycle_verified":
                item.get(
                    "full_original_lifecycle_verified",
                    False
                )
        }

    def verify_resume():

        item = evidence["resume"]

        assert item["status"] == "PASS"

        assert item["passed"] == 7

        assert item["feedback_loop_verified"]

        assert item["previous_user_cleanup_verified"]

        assert item["new_user_cleanup_verified"]

        personalization = item["checks"]["personalization"]

        assert abs(
            personalization["score_delta"] - 0.2
        ) < 1e-8

        return {
            "resume_checks": "7/7",
            "personalization": personalization
        }

    def verify_current_deployment():

        item = evidence["deployment"]

        assert initial["Id"] == item["new_container_id"]

        assert initial["Image"] == item["new_image_id"]

        assert initial["State"]["Health"]["Status"] == (
            "healthy"
        )

        deployment.verify_runtime(initial)

        deployment.verify_http()

        return {
            "deployment_identity_verified": True,
            "runtime_security_verified": True,
            "http_readiness_verified": True
        }

    def verify_backends():

        backends = deployment.verify_backend_connections()

        assert len(backends) == 4

        assert all(
            item["status"] == "PASS"
            for item in backends.values()
        )

        return {
            "backend_connections": "4/4",
            "backends": sorted(backends)
        }

    def verify_test_cleanup():

        output = {}

        for uid in (73, 74):

            state = diagnostics.verify_user_state(uid)

            assert all(
                value == 0
                for value in state["mysql"].values()
            )

            assert all(
                row["active"] == 0
                for row in state["silver"].values()
            )

            assert state["gold"]["user_preferences"] == 0

            output[str(uid)] = state

        return {
            "users_verified": 2,
            "remaining_active_test_data": 0,
            "states": output
        }

    def verify_stability():

        after = deployment.inspect_runtime()

        current = deployment.inspect_container(
            CONTAINER
        )

        assert len(after) == 19
        assert before == after

        assert current["Id"] == initial["Id"]

        assert current["Image"] == initial["Image"]

        assert current["State"]["Running"]

        assert not current["State"]["OOMKilled"]

        assert current["RestartCount"] == (
            initial["RestartCount"]
        )

        assert current["State"]["Health"]["Status"] == (
            "healthy"
        )

        return {
            "runtime_services": len(after),
            "infrastructure_unchanged": True,
            "oom_killed": False,
            "restart_count": current["RestartCount"]
        }

    checks = [
        (1, "Historical preflight", verify_preflight, "EVIDENCE"),
        (2, "Temporal parser V2", verify_temporal, "EVIDENCE"),
        (3, "Temporal V2 deployment", verify_deployment, "EVIDENCE"),
        (4, "Live RAG evidence", verify_rag, "EVIDENCE"),
        (5, "Authentication evidence", verify_auth, "EVIDENCE"),
        (6, "Chat and favorite evidence", verify_chat, "EVIDENCE"),
        (7, "Feedback loop evidence", verify_feedback, "EVIDENCE"),
        (8, "Feedback recovery evidence", verify_resume, "EVIDENCE"),
        (9, "Current deployment identity", verify_current_deployment, "LIVE"),
        (10, "Backend connectivity", verify_backends, "LIVE"),
        (11, "Application source reconciliation", verify_source_inventory, "LIVE"),
        (12, "Gold and Qdrant reconciliation", verify_gold_vector, "LIVE"),
        (13, "Temporal fail-closed guard", verify_temporal_guard, "LIVE"),
        (14, "Synthetic user cleanup", verify_test_cleanup, "LIVE"),
        (15, "Container stability", verify_stability, "LIVE")
    ]

    for number, name, function, scope in checks:

        test(number, name, function, scope)

    def verify_evidence_integrity():

        current = {
            filename: hashlib.sha256(
                (
                    REPORT_DIR / filename
                ).read_bytes()
            ).hexdigest()
            for filename in checksums
        }

        assert current == checksums

        persisted = read_json(REPORT)

        assert len(persisted["results"]) == 15

        return {
            "source_evidence_files": len(current),
            "source_evidence_modified": False,
            "report_persistence_verified": True
        }

    test(
        16,
        "Integrated report integrity",
        verify_evidence_integrity,
        "REPORT"
    )

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    status = (
        "PASS_WITH_LIMITATION"
        if passed == 16
        else "REVIEW_REQUIRED"
    )

    limitations = [
        "Original deployment TC13 lacks initial baseline",
        "Feedback original lifecycle interrupted",
        "Browser UI not verified",
        "Multi-turn reasoning not verified",
        "Gold abnormal end date unresolved",
        "Concurrent load testing pending",
        "Operational inventory update pending"
    ]

    report.update({
        "status": status,
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "container_id": initial["Id"],
        "image_id": initial["Image"],
        "evidence_checks": 8,
        "live_checks": 7,
        "report_checks": 1,
        "new_test_users_created": 0,
        "new_dag_runs_triggered": 0,
        "image_rebuilt": False,
        "database_modified": False,
        "browser_ui_verified": False,
        "limitations": limitations,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": timestamp()
    })

    save_json(REPORT, report)

    print("\n===== CONTAINER E2E FINAL SUMMARY =====")

    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("EVIDENCE_CHECKS: 8")
    print("LIVE_CHECKS: 7")
    print("REPORT_CHECKS: 1")
    print("NEW_TEST_USERS_CREATED: 0")
    print("NEW_DAG_RUNS_TRIGGERED: 0")
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("BROWSER_UI_VERIFIED: False")
    print("LIMITATIONS:", len(limitations))
    print("DURATION_SECONDS:", report["duration_seconds"])
    print("REPORT:", REPORT)

    if failed:

        raise SystemExit(
            "CONTAINER_E2E_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-06-F")
    print("[SUCCESS] TASK-052-06 FUNCTIONAL COMPLETE")


if __name__ == "__main__":
    main()
