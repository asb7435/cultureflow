import ast
import json
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

REPORT = (
    ROOT / "docs/profiling"
    / "rag_temporal_diagnostics_report.json"
)

CONTAINER = "cultureflow-culturelink"

PROBE = r'''
import json
import inspect
import dataclasses

from datetime import date, datetime
from decimal import Decimal
from enum import Enum

from query_parser import QueryParser
from search_filters import SearchFilters
from trino_retriever import TrinoRetriever
from feature_repository import FeatureRepository


def serialize(value):

    if isinstance(value, Enum):
        return serialize(value.value)

    if isinstance(value, dict):
        return {
            str(k): serialize(v)
            for k, v in value.items()
        }

    if isinstance(value, (tuple, list)):
        return [serialize(v) for v in value]

    if dataclasses.is_dataclass(value):
        return serialize(dataclasses.asdict(value))

    if hasattr(value, "model_dump"):
        return serialize(value.model_dump())

    if isinstance(value, (date, datetime)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    if isinstance(value, (str, int, bool, float)):
        return value

    if value is None:
        return None

    if hasattr(value, "__dict__"):
        return serialize(vars(value))

    return {"type": type(value).__name__}


parser = QueryParser()

questions = [
    "문화행사 추천해 줘",
    "오늘 문화행사 추천해 줘",
    "이번 주 문화행사 추천해 줘",
    "다음 주 문화행사 추천해 줘",
    "이번 달 문화행사 추천해 줘",
    "다음 달 문화행사 추천해 줘",
    "2026년 12월 문화행사 추천해 줘",
    "2026년 12월 25일 문화행사 추천해 줘",
    "2026-12-25 문화행사 추천해 줘",
    "12월 25일 문화행사 추천해 줘",
    "1900년 1월에 진행된 행사 추천해 줘",
    "2020년 5월 문화행사 추천해 줘",
    "어제 진행된 문화행사 추천해 줘",
    "2026년 2월 30일 문화행사 추천해 줘",
    "2026년 12월 1일부터 12월 10일까지 전시 추천해 줘"
]

results = []

for index, question in enumerate(questions, 1):

    row = {
        "id": f"DATE{index:02d}",
        "question": question
    }

    try:

        parsed = parser.parse(question)

        row.update({
            "status": "PARSED",
            "parsed": serialize(parsed)
        })

    except Exception as error:

        row.update({
            "status": "ERROR",
            "error_type": type(error).__name__
        })

    results.append(row)


repository = FeatureRepository()

coverage = repository.execute(
    """
    SELECT
        MIN(start_date) AS min_start_date,
        MAX(start_date) AS max_start_date,
        MIN(end_date) AS min_end_date,
        MAX(end_date) AS max_end_date,
        MIN(as_of_date) AS min_as_of_date,
        MAX(as_of_date) AS max_as_of_date,
        COUNT(*) AS row_count
    FROM cultureflow.gold.event_recommendation
    """
)

historical = repository.execute(
    """
    SELECT COUNT(*) AS row_count
    FROM cultureflow.gold.event_recommendation
    WHERE start_date <= DATE '1900-01-31'
      AND end_date >= DATE '1900-01-01'
    """
)

future = repository.execute(
    """
    SELECT COUNT(*) AS row_count
    FROM cultureflow.gold.event_recommendation
    WHERE start_date <= DATE '2026-12-25'
      AND end_date >= DATE '2026-12-25'
    """
)

interfaces = {}

for cls in (SearchFilters, TrinoRetriever):

    methods = {}

    for name, method in vars(cls).items():

        if name.startswith("_"):
            continue

        if inspect.isfunction(method):

            methods[name] = str(
                inspect.signature(method)
            )

    interfaces[cls.__name__] = {
        "constructor": str(inspect.signature(cls)),
        "methods": methods
    }

print(
    "FINAL_RESULT:",
    json.dumps({
        "parser_cases": results,
        "gold_coverage": serialize(coverage),
        "historical_gold_count": int(
            historical[0]["row_count"]
        ),
        "christmas_gold_count": int(
            future[0]["row_count"]
        ),
        "interfaces": interfaces
    }, ensure_ascii=False)
)
'''


def main():

    print("===== RAG TEMPORAL DIAGNOSTICS =====")

    source_files = [
        "query_parser.py",
        "search_filters.py",
        "trino_retriever.py",
        "rag_chain.py"
    ]

    sources = {}

    for filename in source_files:

        path = ROOT / "src/rag" / filename

        source = path.read_text(
            encoding="utf-8"
        )

        ast.parse(source)

        sources[filename] = source

    print("[PASS] TC01 Source inventory")

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", PROBE
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    if process.returncode != 0:
        print("PROCESS_EXIT_CODE:", process.returncode)
        raise SystemExit("TEMPORAL_PROBE_FAILED")

    lines = [
        line for line in process.stdout.splitlines()
        if line.startswith("FINAL_RESULT:")
    ]

    assert lines

    live = json.loads(
        lines[-1].split("FINAL_RESULT:", 1)[1]
    )

    print("[PASS] TC02 Container diagnostic execution")

    print("\n===== DATE PARSER RESULTS =====")

    for row in live["parser_cases"]:

        print(
            row["id"],
            "|",
            row["question"]
        )

        print(
            "  RESULT:",
            json.dumps(
                row.get("parsed", {
                    "error_type": row.get("error_type")
                }),
                ensure_ascii=False
            )
        )

    assert len(live["parser_cases"]) == 15

    print("[PASS] TC03 Date parser inventory")

    print("\n===== GOLD DATE COVERAGE =====")

    print(
        json.dumps(
            live["gold_coverage"],
            ensure_ascii=False
        )
    )

    print(
        "HISTORICAL_GOLD_COUNT:",
        live["historical_gold_count"]
    )

    print(
        "CHRISTMAS_GOLD_COUNT:",
        live["christmas_gold_count"]
    )

    print("[PASS] TC04 Date range SQL diagnostics")

    print("\n===== FILTER INTERFACES =====")

    print(
        json.dumps(
            live["interfaces"],
            ensure_ascii=False,
            indent=2
        )
    )

    print("\n===== DATE FILTER SOURCE =====")

    # Print source needed for the next targeted correction.
    # Do not read or print .env or runtime credentials.

    for filename in (
        "query_parser.py",
        "search_filters.py"
    ):

        print("\nSOURCE_FILE:", filename)
        print(sources[filename])

    for filename in (
        "trino_retriever.py",
        "rag_chain.py"
    ):

        source = sources[filename]
        tree = ast.parse(source)

        print("\nSOURCE_FILE:", filename)

        for node in ast.walk(tree):

            if not isinstance(
                node, ast.FunctionDef
            ):
                continue

            segment = ast.get_source_segment(
                source, node
            )

            if not segment:
                continue

            if (
                "start_date" in segment
                or "end_date" in segment
                or node.name == "answer"
            ):

                print(segment)
                print()

    print("[PASS] TC05 Date filter source discovery")

    report = {
        "task": "TASK-052-06-B-01",
        "status": "PASS",
        "scope": "DIAGNOSTICS_ONLY",
        "parser_case_count": len(
            live["parser_cases"]
        ),
        "historical_gold_count":
            live["historical_gold_count"],
        "diagnostics": live,
        "application_source_modified": False,
        "database_modified": False,
        "llm_invoked": False,
        "image_rebuilt": False,
        "containers_restarted": 0,
        "defect_resolved": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== TEMPORAL DIAGNOSTICS SUMMARY =====")
    print("DIAGNOSTIC_STATUS: PASS")
    print("PARSER_CASES: 15")
    print(
        "HISTORICAL_GOLD_COUNT:",
        live["historical_gold_count"]
    )
    print("APPLICATION_SOURCE_MODIFIED: False")
    print("LLM_INVOKED: False")
    print("IMAGE_REBUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("DEFECT_RESOLVED: False")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-052-06-B-01")


if __name__ == "__main__":
    main()
