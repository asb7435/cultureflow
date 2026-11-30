import json
import re
import os
import sqlite3
import hashlib
import subprocess
import uuid

from pathlib import Path, PurePosixPath
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit, unquote

import requests


ROOT = Path(__file__).resolve().parents[1]

CONTAINER = "cultureflow-iceberg-rest"

CATALOG_URL = "http://127.0.0.1:18181"

BACKUP_ROOT = ROOT / "data/backups/catalog"

REPORT_PATH = (
    ROOT
    / "docs/profiling/catalog_backup_report.json"
)

SESSION = requests.Session()
SESSION.trust_env = False


def docker(*args, timeout=120):

    result = subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"DOCKER_COMMAND_FAILED: {args[0]}"
        )

    return result.stdout.strip()


def inspect():

    return json.loads(
        docker("inspect", CONTAINER)
    )[0]


def get_catalog_uri(info):

    for entry in info["Config"]["Env"]:

        key, _, value = entry.partition("=")

        if key == "CATALOG_URI":

            return value

    raise RuntimeError("CATALOG_URI_NOT_FOUND")


def resolve_database_path(info):

    uri = get_catalog_uri(info)

    assert uri.startswith("jdbc:sqlite:")

    value = uri[len("jdbc:sqlite:"):]

    assert ":memory:" not in value

    assert "mode=memory" not in value

    if value.startswith("file:"):

        parsed = urlsplit(value)

        value = unquote(parsed.path)

    else:

        value = value.split("?", 1)[0]

    assert value

    assert re.fullmatch(
        r"[A-Za-z0-9_./-]+",
        value
    ), "UNSUPPORTED_SQLITE_PATH"

    path = PurePosixPath(value)

    if not path.is_absolute():

        workdir = docker(
            "exec",
            CONTAINER,
            "sh",
            "-c",
            "readlink /proc/1/cwd"
        )

        assert workdir.startswith("/")

        path = (
            PurePosixPath(workdir)
            / path
        )

    resolved = docker(
        "exec",
        CONTAINER,
        "readlink",
        "-f",
        str(path)
    )

    docker(
        "exec",
        CONTAINER,
        "test",
        "-f",
        resolved
    )

    return resolved


def rest_get(path):

    response = SESSION.get(
        CATALOG_URL + path,
        timeout=30
    )

    response.raise_for_status()

    return response.json()


def catalog_manifest():

    from urllib.parse import quote

    namespaces = rest_get(
        "/v1/namespaces"
    )["namespaces"]

    tables = []

    for namespace in namespaces:

        encoded = quote(
            "\x1f".join(namespace),
            safe=""
        )

        identifiers = rest_get(
            f"/v1/namespaces/{encoded}/tables"
        )["identifiers"]

        for item in identifiers:

            name = quote(
                item["name"],
                safe=""
            )

            metadata = rest_get(
                f"/v1/namespaces/{encoded}"
                f"/tables/{name}"
            )

            tables.append({
                "namespace": item["namespace"],
                "name": item["name"],
                "metadata_location": metadata[
                    "metadata-location"
                ]
            })

    tables.sort(
        key=lambda row: (
            row["namespace"],
            row["name"]
        )
    )

    return {
        "namespaces": sorted(namespaces),
        "tables": tables
    }


def find_backup_tool():

    result = docker(
        "exec",
        CONTAINER,
        "sh",
        "-c",
        """
if command -v sqlite3 >/dev/null 2>&1; then
    echo sqlite3
elif command -v python3 >/dev/null 2>&1 &&
     python3 -c 'import sqlite3' 2>/dev/null; then
    echo python3
else
    echo unavailable
fi
"""
    )

    return result


def online_backup(source, destination, tool):

    temp_path = (
        "/tmp/cultureflow-catalog-"
        + uuid.uuid4().hex
        + ".sqlite"
    )

    try:

        if tool == "sqlite3":

            docker(
                "exec",
                CONTAINER,
                "sqlite3",
                "-readonly",
                source,
                ".timeout 30000",
                f".backup {temp_path}",
                timeout=180
            )

        elif tool == "python3":

            code = """
import sqlite3
import sys

from pathlib import Path

source = Path(sys.argv[1]).as_uri() + "?mode=ro"

with sqlite3.connect(
    source,
    uri=True,
    timeout=30
) as original:

    with sqlite3.connect(
        sys.argv[2]
    ) as backup:

        original.backup(
            backup,
            pages=128,
            sleep=0.1
        )
"""

            docker(
                "exec",
                CONTAINER,
                "python3",
                "-c",
                code,
                source,
                temp_path,
                timeout=180
            )

        else:

            raise RuntimeError(
                "ONLINE_BACKUP_TOOL_UNAVAILABLE"
            )

        docker(
            "cp",
            f"{CONTAINER}:{temp_path}",
            str(destination)
        )

        os.chmod(destination, 0o600)

    finally:

        subprocess.run(
            [
                "docker",
                "exec",
                CONTAINER,
                "rm",
                "-f",
                temp_path
            ],
            capture_output=True,
            timeout=30
        )


def verify_backup(path, manifest):

    uri = path.as_uri() + "?mode=ro"

    with sqlite3.connect(
        uri,
        uri=True
    ) as connection:

        integrity = connection.execute(
            "PRAGMA integrity_check"
        ).fetchall()

        assert integrity == [
            ("ok",)
        ], "SQLITE_INTEGRITY_FAILURE"

        tables = {
            row[0]
            for row in connection.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type = 'table'
                """
            )
        }

        assert "iceberg_tables" in tables

        columns = {
            row[1]
            for row in connection.execute(
                "PRAGMA table_info(iceberg_tables)"
            )
        }

        required = {
            "table_namespace",
            "table_name",
            "metadata_location"
        }

        assert required <= columns

        rows = connection.execute(
            """
            SELECT
                table_namespace,
                table_name,
                metadata_location
            FROM iceberg_tables
            """
        ).fetchall()

        actual = {
            (namespace, table): location
            for namespace, table, location in rows
        }

        expected = {
            (
                ".".join(item["namespace"]),
                item["name"]
            ): item["metadata_location"]
            for item in manifest["tables"]
        }

        assert actual == expected, (
            "CATALOG_BACKUP_METADATA_MISMATCH"
        )

    return {
        "integrity": "PASS",
        "sqlite_tables": sorted(tables),
        "registered_tables": len(actual),
        "metadata_mismatches": 0
    }


def main():

    started_at = datetime.now(
        ZoneInfo("Asia/Seoul")
    )

    backup_dir = (
        BACKUP_ROOT
        / started_at.strftime(
            "%Y%m%d_%H%M%S_%f"
        )
    )

    backup_dir.mkdir(
        parents=True,
        mode=0o700
    )

    print("===== CATALOG BACKUP =====")

    # TC01: 현재 Catalog 컨테이너 확인

    before = inspect()

    assert before["State"]["Running"]

    print("[PASS] TC01 Catalog running")

    # TC02: SQLite 실제 파일 위치 확인

    database_path = resolve_database_path(
        before
    )

    print("[PASS] TC02 SQLite file resolved")

    print("SQLITE_PATH:", database_path)

    size = docker(
        "exec",
        CONTAINER,
        "stat",
        "-c",
        "%s",
        database_path
    )

    print("SQLITE_BYTES:", size)

    # TC03: 실제 파일의 외부 Mount 여부 확인

    mounted = False

    for mount in before.get("Mounts", []):

        destination = PurePosixPath(
            mount["Destination"]
        )

        if PurePosixPath(
            database_path
        ).is_relative_to(destination):

            mounted = True

    print("[PASS] TC03 Mount inspection")

    print("CATALOG_FILE_MOUNTED:", mounted)

    # TC04: REST Catalog 등록 정보 백업

    manifest_before = catalog_manifest()

    assert manifest_before["tables"]

    manifest_path = (
        backup_dir / "catalog_manifest.json"
    )

    manifest_path.write_text(
        json.dumps(
            manifest_before,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("[PASS] TC04 Catalog manifest export")

    print(
        "REGISTERED_TABLES:",
        len(manifest_before["tables"])
    )

    # TC05: Online Backup 도구 확인

    tool = find_backup_tool()

    print("BACKUP_TOOL:", tool)

    if tool == "unavailable":

        print(
            "[BLOCKED] Online SQLite backup "
            "tool is not installed"
        )

        print(
            "MANIFEST_SAVED:",
            manifest_path
        )

        print(
            "No live database file was copied"
        )

        print(
            "Catalog container was not restarted"
        )

        raise RuntimeError(
            "ONLINE_BACKUP_TOOL_UNAVAILABLE"
        )

    print("[PASS] TC05 Backup tool available")

    # TC06: SQLite Online Backup

    backup_path = (
        backup_dir / "catalog.sqlite"
    )

    online_backup(
        database_path,
        backup_path,
        tool
    )

    assert backup_path.is_file()

    assert backup_path.stat().st_size > 0

    print("[PASS] TC06 Online SQLite backup")

    # TC07: 백업 도중 Catalog 변경 여부 확인

    manifest_after = catalog_manifest()

    assert (
        manifest_before == manifest_after
    ), "CATALOG_CHANGED_DURING_BACKUP"

    print("[PASS] TC07 Source catalog stability")

    # TC08: SQLite 무결성 및 REST 등록 정보 대조

    verification = verify_backup(
        backup_path,
        manifest_after
    )

    print("[PASS] TC08 Backup integrity")

    print(
        json.dumps(
            verification,
            ensure_ascii=False
        )
    )

    # TC09: 백업 SHA-256 생성

    digest = hashlib.sha256(
        backup_path.read_bytes()
    ).hexdigest()

    checksum_path = (
        backup_dir / "catalog.sha256"
    )

    checksum_path.write_text(
        f"{digest}  catalog.sqlite\n",
        encoding="utf-8"
    )

    assert len(digest) == 64

    print("[PASS] TC09 Backup checksum")

    # TC10: 기존 컨테이너 유지 여부 확인

    after = inspect()

    assert before["Id"] == after["Id"]

    assert (
        before["State"]["StartedAt"]
        == after["State"]["StartedAt"]
    )

    assert after["State"]["Running"]

    print("[PASS] TC10 Catalog container preserved")

    report = {
        "task": "TASK-050-03-01",
        "status": "PASS",
        "test_cases": 10,
        "passed": 10,
        "failed": 0,
        "database_path": database_path,
        "catalog_file_mounted": mounted,
        "backup_tool": tool,
        "backup_path": str(
            backup_path.relative_to(ROOT)
        ),
        "backup_bytes": backup_path.stat().st_size,
        "backup_sha256": digest,
        "manifest_path": str(
            manifest_path.relative_to(ROOT)
        ),
        "verification": verification,
        "container_restarted": False,
        "container_recreated": False,
        "restore_test_performed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT_PATH.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== CATALOG BACKUP SUMMARY =====")

    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")

    print("BACKUP_BYTES:", report["backup_bytes"])

    print("SQLITE_INTEGRITY: PASS")

    print(
        "REGISTERED_TABLES:",
        verification["registered_tables"]
    )

    print(
        "METADATA_MISMATCHES:",
        verification["metadata_mismatches"]
    )

    print("SHA256:", digest)

    print("CATALOG_RESTARTED: 0")

    print("BACKUP:", backup_path)

    print("REPORT:", REPORT_PATH)

    print("[SUCCESS] TASK-050-03-01")


if __name__ == "__main__":

    main()
