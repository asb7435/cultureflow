import os
import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]

TEST_DIR = ROOT / "tests"

REPORT_DIR = ROOT / "docs/profiling"

LOG_DIR = REPORT_DIR / "rag_regression"

LOG_DIR.mkdir(
    parents=True,
    exist_ok=True
)


SUITES = {
    "QUERY_PARSER": [
        "test_query_parser.py"
    ],

    "TRINO_RETRIEVER": [
        "test_trino_retriever.py"
    ],

    "QDRANT_RETRIEVER": [
        "test_qdrant_retriever.py"
    ],

    "HYBRID_RETRIEVER": [
        "test_hybrid_retriever.py"
    ],

    "PERSONALIZED_RANKER": [
        "test_personalized_ranker.py"
    ],

    "RESPONSE_VALIDATOR": [
        "test_response_validator.py",
        "test_rag_response_validator.py"
    ],

    "RAG_CHAIN": [
        "test_rag_chain.py",
        "test_rag_chain_regression.py",
        "test_rag_regression.py",
        "test_rag_structured_response.py",
        "test_rag_structured.py"
    ],

    "RAG_E2E": [
        "test_rag_e2e.py",
        "test_rag_end_to_end.py"
    ]
}


def discover_suites():

    discovered = {}

    missing = []

    for suite, filenames in SUITES.items():

        matches = [
            TEST_DIR / filename

            for filename in filenames

            if (TEST_DIR / filename).is_file()
        ]

        if not matches:

            missing.append(suite)

            continue

        discovered[suite] = matches

    return discovered, missing


def run_suite(suite, path):

    started = time.monotonic()

    log_path = (
        LOG_DIR
        / f"{path.stem}.txt"
    )

    env = os.environ.copy()

    env[
        "CULTURELINK_ACTIVITY_TRACKING"
    ] = "0"

    env["PYTHONUNBUFFERED"] = "1"

    try:

        with log_path.open(
            "w",
            encoding="utf-8"
        ) as log:

            result = subprocess.run(
                [
                    sys.executable,
                    "-u",
                    str(path)
                ],

                cwd=ROOT,

                env=env,

                stdout=log,

                stderr=subprocess.STDOUT,

                timeout=600
            )

        exit_code = result.returncode

        output = log_path.read_text(
            encoding="utf-8",
            errors="replace"
        )

        lines = output.splitlines()

        explicit_failure = any(
            line.strip().startswith(
                "[FAIL]"
            )
            for line in lines
        )

        success_marker = any(
            line.strip().startswith(
                ("[SUCCESS]", "[PASS]")
            )
            for line in lines
        )

        passed = (
            exit_code == 0
            and not explicit_failure
            and success_marker
        )

        error = None

        if not passed:

            error = "\n".join(
                lines[-30:]
            )

    except subprocess.TimeoutExpired:

        passed = False

        exit_code = None

        error = "TEST_TIMEOUT"

    duration = round(
        time.monotonic() - started,
        3
    )

    status = "PASS" if passed else "FAIL"

    print(
        f"[{status}]",
        suite,
        "| FILE:", path.name,
        "| SECONDS:", duration,
        flush=True
    )

    if not passed:

        print(error)

    return {
        "suite": suite,
        "file": path.name,
        "status": status,
        "exit_code": exit_code,
        "duration_seconds": duration,
        "log": str(
            log_path.relative_to(ROOT)
        ),
        "error": error
    }


def main():

    started = time.monotonic()

    print("===== DISCOVER REGRESSION SUITES =====")

    discovered, missing = discover_suites()

    for suite, paths in discovered.items():

        print(
            suite + ":",
            ", ".join(
                path.name for path in paths
            )
        )

    if missing:

        print(
            "MISSING_SUITES:",
            missing
        )

        print(
            "AVAILABLE_TEST_FILES:"
        )

        for path in sorted(
            TEST_DIR.glob("test_*.py")
        ):

            print(path.name)

    results = []

    print("\n===== RUN REGRESSION SUITES =====")

    for suite, paths in discovered.items():

        for path in paths:

            result = run_suite(
                suite,
                path
            )

            results.append(result)

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = sum(
        row["status"] == "FAIL"
        for row in results
    )

    complete = (
        not missing
        and failed == 0
        and bool(results)
    )

    summary = {
        "task": "TASK-046-02",

        "status":
            "PASS" if complete else "FAIL",

        "expected_suite_groups":
            len(SUITES),

        "discovered_suite_groups":
            len(discovered),

        "missing_suite_groups":
            missing,

        "executed_test_files":
            len(results),

        "passed_test_files":
            passed,

        "failed_test_files":
            failed,

        "results":
            results,

        "duration_seconds":
            round(
                time.monotonic() - started,
                3
            ),

        "checked_at":
            datetime.now(
                ZoneInfo("Asia/Seoul")
            ).isoformat()
    }

    output = (
        REPORT_DIR
        / "rag_full_regression_report.json"
    )

    output.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== RAG REGRESSION SUMMARY =====")

    print(
        "EXPECTED_SUITE_GROUPS:",
        len(SUITES)
    )

    print(
        "DISCOVERED_SUITE_GROUPS:",
        len(discovered)
    )

    print(
        "MISSING_SUITE_GROUPS:",
        len(missing)
    )

    print(
        "EXECUTED_TEST_FILES:",
        len(results)
    )

    print("PASSED_TEST_FILES:", passed)

    print("FAILED_TEST_FILES:", failed)

    print(
        "TOTAL_DURATION_SECONDS:",
        summary["duration_seconds"]
    )

    print("REPORT:", output)

    assert complete, (
        "REGRESSION_VALIDATION_INCOMPLETE"
    )

    print(
        "[SUCCESS] RAG full regression"
    )


if __name__ == "__main__":

    main()
