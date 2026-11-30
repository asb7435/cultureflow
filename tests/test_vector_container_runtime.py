import ast
import csv
import io
import os
import sys
import json
import subprocess
import tempfile
import fcntl

from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

import index_gold_events as base
import sync_gold_events as sync


def get_gold_sql():

    source = (
        ROOT
        / "src/rag/index_gold_events.py"
    ).read_text(
        encoding="utf-8"
    )

    tree = ast.parse(source)

    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "read_gold_events"
    )

    assignment = next(
        node
        for node in function.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id == "sql"
            for target in node.targets
        )
    )

    return ast.literal_eval(
        assignment.value
    )


def legacy_cli_read():

    result = subprocess.run(
        [
            "docker", "exec",
            "-e", "TRINO_PAGER=cat",
            "cultureflow-trino",
            "trino",
            "--output-format", "CSV",
            "--execute", get_gold_sql()
        ],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=180
    )

    return [
        json.loads(row[0])

        for row in csv.reader(
            io.StringIO(result.stdout)
        )
    ]


def main():

    # TC01: 기본 연결 주소

    assert base.QDRANT_URL == (
        "http://127.0.0.1:16333"
    )

    assert base.OLLAMA_URL == (
        "http://127.0.0.1:11435"
    )

    print("[PASS] TC01 Host runtime defaults")

    # TC02: 환경변수 기반 설정 검증

    env = os.environ.copy()

    env.update({
        "CULTUREFLOW_TRINO_HOST":
            "trino",

        "CULTUREFLOW_TRINO_PORT":
            "8080",

        "CULTUREFLOW_QDRANT_URL":
            "http://qdrant:6333/",

        "CULTUREFLOW_OLLAMA_URL":
            "http://ollama:11434/",

        "CULTUREFLOW_VECTOR_LOCK_PATH":
            "/tmp/cultureflow-test.lock"
    })

    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys

sys.path.insert(0, "src/rag")

import index_gold_events as base
import sync_gold_events as sync

assert base.QDRANT_URL == "http://qdrant:6333"
assert base.OLLAMA_URL == "http://ollama:11434"

assert str(sync.LOCK_PATH) == (
    "/tmp/cultureflow-test.lock"
)
"""
        ],

        cwd=ROOT,

        env=env,

        check=True
    )

    print("[PASS] TC02 Container configuration")

    # TC03: 기존 CLI 데이터 조회

    legacy = legacy_cli_read()

    assert legacy

    print("[PASS] TC03 Legacy source extraction")

    # TC04: 신규 DB API 데이터 조회
    # Docker CLI 호출 없이 동작하는지 확인

    with patch(
        "subprocess.run",
        side_effect=AssertionError(
            "DOCKER_CLI_NOT_ALLOWED"
        )
    ):

        current = base.read_gold_events()

    assert current

    print("[PASS] TC04 Docker independent extraction")

    # TC05: 기존/신규 데이터 값 전수 비교

    assert legacy == current

    assert len(legacy) == len(current)

    assert all(
        len(row) == 19
        for row in current
    )

    print("[PASS] TC05 Full source reconciliation")

    print("LEGACY_ROWS:", len(legacy))
    print("DB_API_ROWS:", len(current))
    print("FIELDS_PER_ROW: 19")
    print("VALUE_MISMATCHES: 0")

    # TC06: 원천 Fingerprint 호환성

    assert (
        sync.source_fingerprint(legacy)
        == sync.source_fingerprint(current)
    )

    print("[PASS] TC06 Source fingerprint compatibility")

    # TC07: 기존 벡터 문서 생성 호환성

    digest = base.validate_model()

    old_documents = base.build_documents(
        legacy,
        digest
    )

    new_documents = base.build_documents(
        current,
        digest
    )

    assert len(old_documents) == (
        len(new_documents)
    )

    def normalize(documents):

        return {
            doc["id"]: {
                key: value

                for key, value
                in doc["payload"].items()

                if key != "indexed_at"
            }

            for doc in documents
        }

    assert normalize(old_documents) == (
        normalize(new_documents)
    )

    print("[PASS] TC07 Vector document compatibility")

    # TC08: 중복 동기화 실행 차단
    # 운영 잠금 파일 대신 임시 파일 사용

    with tempfile.TemporaryDirectory() as directory:

        lock_path = (
            Path(directory)
            / ".vector_sync.lock"
        )

        with lock_path.open("a+") as lock:

            fcntl.flock(
                lock,
                fcntl.LOCK_EX
                | fcntl.LOCK_NB
            )

            with patch.object(
                sync,
                "LOCK_PATH",
                lock_path
            ):

                try:

                    sync.sync_production()

                except RuntimeError as error:

                    assert str(error) == (
                        "VECTOR_SYNC_ALREADY_RUNNING"
                    )

                else:

                    raise AssertionError(
                        "LOCK_NOT_ENFORCED"
                    )

    print("[PASS] TC08 Concurrent sync protection")

    # TC09: 현재 운영 인덱스 정합성
    # 벡터 삽입/삭제 없이 읽기 전용 검증

    count = base.reconcile(
        new_documents
    )

    assert count == len(current)

    print("[PASS] TC09 Production index reconciliation")

    print("\n===== VECTOR RUNTIME SUMMARY =====")
    print("TEST_CASES: 9")
    print("PASSED: 9")
    print("FAILED: 0")
    print("TRINO_DB_API: PASS")
    print("ENV_CONFIGURATION: PASS")
    print("SOURCE_COMPATIBILITY: PASS")
    print("DOCUMENT_COMPATIBILITY: PASS")
    print("CONCURRENT_LOCK: PASS")
    print("PRODUCTION_INDEX: PASS")
    print("PRODUCTION_POINTS:", count)
    print("[SUCCESS] Vector container runtime")


if __name__ == "__main__":

    main()
