import os
import sys
import json
import time
import uuid
import sqlite3
import hashlib
import tempfile
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.parse import quote

import requests


ROOT = Path(__file__).resolve().parents[1]

PRODUCTION = "cultureflow-iceberg-rest"

NETWORK = "cultureflow_cultureflow-network"

BACKUP_REPORT = (
    ROOT / "docs/profiling/catalog_backup_report.json"
)

OUTPUT_REPORT = (
    ROOT / "docs/profiling/catalog_restore_report.json"
)

SESSION = requests.Session()
SESSION.trust_env = False

TOKEN = uuid.uuid4().hex[:12]

TEST_CONTAINER = (
    "cultureflow-catalog-restore-test-" + TOKEN
)

TEST_VOLUME = (
    "cultureflow-catalog-restore-test-" + TOKEN
)

TEST_URL = "http://127.0.0.1:18182"

DATABASE_PATH = "/catalog/catalog.sqlite"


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


def inspect(name):

    return json.loads(
        docker("inspect", name)
    )[0]


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def rest_get(path):

    response = SESSION.get(
        TEST_URL + path,
        timeout=30
    )

    response.raise_for_status()

    return response.json()


def read_manifest():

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
                "metadata_location":
                    metadata["metadata-location"]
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


def wait_ready():

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        try:

            response = SESSION.get(
                TEST_URL + "/v1/config",
                timeout=3
            )

            if response.status_code == 200:

                return

        except requests.RequestException:

            pass

        time.sleep(2)

    raise TimeoutError(
        "RESTORE_CATALOG_STARTUP_TIMEOUT"
    )


def write_environment(path, production):

    environment = {}

    for entry in production["Config"]["Env"]:

        key, separator, value = entry.partition("=")

        if not separator:
            continue

        if key.startswith(
            ("CATALOG_", "AWS_")
        ):

            environment[key] = value

    environment["CATALOG_URI"] = (
        "jdbc:sqlite:" + DATABASE_PATH
    )

    assert environment.get(
        "CATALOG_CATALOG__IMPL"
    ) == "org.apache.iceberg.jdbc.JdbcCatalog"

    assert "CATALOG_WAREHOUSE" in environment

    assert all(
        "\n" not in value
        and "\r" not in value
        for value in environment.values()
    )

    path.write_text(
        "".join(
            f"{key}={value}\n"
            for key, value in environment.items()
        ),
        encoding="utf-8"
    )

    os.chmod(path, 0o600)


def start_catalog(image, env_file):

    container_id = docker(
        "run",
        "-d",
        "--name", TEST_CONTAINER,
        "--label",
        "cultureflow.purpose=catalog-restore-test",
        "--network", NETWORK,
        "--publish",
        "127.0.0.1:18182:8181",
        "--memory", "512m",
        "--cpus", "1.0",
        "--env-file", str(env_file),
        "--mount",
        f"type=volume,source={TEST_VOLUME},target=/catalog",
        image
    )

    wait_ready()

    return container_id


def verify_mount():

    info = inspect(TEST_CONTAINER)

    mounts = [
        mount
        for mount in info["Mounts"]
        if (
            mount["Type"] == "volume"
            and mount["Name"] == TEST_VOLUME
            and mount["Destination"] == "/catalog"
        )
    ]

    assert len(mounts) == 1

    assert mounts[0]["RW"] is True

    return info


def remove_test_container():

    result = subprocess.run(
        [
            "docker", "inspect",
            TEST_CONTAINER
        ],
        capture_output=True,
        timeout=30
    )

    if result.returncode == 0:

        info = inspect(TEST_CONTAINER)

        assert (
            info["Config"]["Labels"].get(
                "cultureflow.purpose"
            )
            == "catalog-restore-test"
        )

        docker(
            "rm", "-f",
            TEST_CONTAINER
        )


def remove_test_volume():

    result = subprocess.run(
        [
            "docker", "volume",
            "inspect", TEST_VOLUME
        ],
        capture_output=True,
        text=True,
        timeout=30
    )

    if result.returncode == 0:

        info = json.loads(
            result.stdout
        )[0]

        assert (
            info.get("Labels", {}).get(
                "cultureflow.purpose"
            )
            == "catalog-restore-test"
        )

        docker(
            "volume", "rm",
            TEST_VOLUME
        )


def main():

    started = time.monotonic()

    print("===== CATALOG RESTORE TEST =====")

    production_before = inspect(
        PRODUCTION
    )

    assert production_before[
        "State"
    ]["Running"]

    # 현재 실행 중인 이미지 ID를 그대로 사용한다.

    image = production_before["Image"]

    # TC01: 검증 완료된 백업 증적 확인

    backup = json.loads(
        BACKUP_REPORT.read_text(
            encoding="utf-8"
        )
    )

    assert backup["status"] == "PASS"

    backup_path = (
        ROOT / backup["backup_path"]
    )

    manifest_path = (
        ROOT / backup["manifest_path"]
    )

    assert backup_path.is_file()

    assert manifest_path.is_file()

    assert (
        sha256(backup_path)
        == backup["backup_sha256"]
    )

    expected = json.loads(
        manifest_path.read_text(
            encoding="utf-8"
        )
    )

    print("[PASS] TC01 Verified backup evidence")

    print(
        "BACKUP_TABLES:",
        len(expected["tables"])
    )

    print(
        "BACKUP_NAMESPACES:",
        len(expected["namespaces"])
    )

    # TC02: 백업 파일 무결성 재검증

    with sqlite3.connect(
        backup_path.as_uri() + "?mode=ro",
        uri=True
    ) as connection:

        integrity = connection.execute(
            "PRAGMA integrity_check"
        ).fetchall()

        assert integrity == [("ok",)]

    print("[PASS] TC02 Backup integrity")

    first_id = None
    second_id = None

    with tempfile.TemporaryDirectory() as directory:

        temp = Path(directory)

        env_file = temp / "catalog.env"

        write_environment(
            env_file,
            production_before
        )

        # 원본 백업의 권한을 변경하지 않는다.

        restore_copy = temp / "catalog.sqlite"

        restore_copy.write_bytes(
            backup_path.read_bytes()
        )

        os.chmod(restore_copy, 0o644)

        try:

            # TC03: 완전히 독립된 테스트 Volume 생성

            docker(
                "volume", "create",
                "--label",
                "cultureflow.purpose=catalog-restore-test",
                TEST_VOLUME
            )

            print(
                "[PASS] TC03 Isolated test volume"
            )

            # TC04: 백업 파일을 신규 Volume에 복원
            # 원본 백업은 읽기 전용 Mount로 연결한다.

            docker(
                "run",
                "--rm",
                "--network", "none",
                "--user", "0:0",
                "--entrypoint", "/bin/sh",
                "--mount",
                f"type=bind,source={restore_copy},target=/backup/catalog.sqlite,readonly",
                "--mount",
                f"type=volume,source={TEST_VOLUME},target=/catalog",
                image,
                "-ec",
                """
test ! -e /catalog/catalog.sqlite

cp /backup/catalog.sqlite /catalog/catalog.sqlite

chown 1000:1000 /catalog
chown 1000:1000 /catalog/catalog.sqlite

chmod 700 /catalog
chmod 600 /catalog/catalog.sqlite
"""
            )

            print(
                "[PASS] TC04 Database restored to volume"
            )

            # TC05: 별도 REST Catalog 시작

            first_id = start_catalog(
                image,
                env_file
            )

            print(
                "[PASS] TC05 Restored REST Catalog ready"
            )

            # TC06: 실제 Volume 연결 확인

            info = verify_mount()

            assert info["Id"] != (
                production_before["Id"]
            )

            print(
                "[PASS] TC06 Persistent mount verified"
            )

            # TC07: Namespace 정합성

            restored = read_manifest()

            assert (
                restored["namespaces"]
                == expected["namespaces"]
            )

            print(
                "[PASS] TC07 Namespace reconciliation"
            )

            # TC08: 등록 테이블 및 Metadata Location 대조

            assert (
                restored["tables"]
                == expected["tables"]
            ), "RESTORE_METADATA_MISMATCH"

            print(
                "[PASS] TC08 Full table reconciliation"
            )

            print(
                "RESTORED_TABLES:",
                len(restored["tables"])
            )

            print("METADATA_MISMATCHES: 0")

            # TC09: Iceberg Table Metadata 읽기 검증

            for table in restored["tables"]:

                namespace = quote(
                    "\x1f".join(
                        table["namespace"]
                    ),
                    safe=""
                )

                name = quote(
                    table["name"],
                    safe=""
                )

                result = rest_get(
                    f"/v1/namespaces/{namespace}"
                    f"/tables/{name}"
                )

                metadata = result["metadata"]

                assert "table-uuid" in metadata

                assert "schemas" in metadata

                assert metadata["location"].startswith(
                    "s3://warehouse/"
                )

            print(
                "[PASS] TC09 Iceberg metadata accessibility"
            )

            # TC10: 테스트 컨테이너만 삭제 후 재생성
            # 기존 운영 Catalog는 변경하지 않는다.

            remove_test_container()

            second_id = start_catalog(
                image,
                env_file
            )

            assert first_id != second_id

            verify_mount()

            print(
                "[PASS] TC10 Test container recreated"
            )

            # TC11: 재생성 후 동일 Volume 복구 결과

            restored_again = read_manifest()

            assert restored_again == restored

            assert restored_again == expected

            print(
                "[PASS] TC11 Catalog persistence after recreation"
            )

        finally:

            remove_test_container()

            remove_test_volume()

    # TC12: 기존 운영 Catalog 보존 여부

    production_after = inspect(
        PRODUCTION
    )

    assert (
        production_before["Id"]
        == production_after["Id"]
    )

    assert (
        production_before["State"]["StartedAt"]
        == production_after["State"]["StartedAt"]
    )

    assert production_after["State"]["Running"]

    assert (
        sha256(backup_path)
        == backup["backup_sha256"]
    )

    print(
        "[PASS] TC12 Production catalog and backup preserved"
    )

    report = {
        "task": "TASK-050-03-02",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "backup_path": backup["backup_path"],
        "backup_sha256": backup["backup_sha256"],
        "namespace_count": len(
            expected["namespaces"]
        ),
        "table_count": len(
            expected["tables"]
        ),
        "metadata_mismatches": 0,
        "restore_verified": True,
        "test_container_recreation_verified": True,
        "test_volume_persistence_verified": True,
        "production_restarted": False,
        "production_recreated": False,
        "production_volume_removed": False,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    OUTPUT_REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== CATALOG RESTORE SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("RESTORE: PASS")
    print("SQLITE_INTEGRITY: PASS")
    print("NAMESPACES:", report["namespace_count"])
    print("RESTORED_TABLES:", report["table_count"])
    print("METADATA_MISMATCHES: 0")
    print("TEST_VOLUME_PERSISTENCE: PASS")
    print("TEST_CONTAINER_RECREATION: PASS")
    print("PRODUCTION_RESTARTED: 0")
    print("PRODUCTION_RECREATED: 0")
    print("PRODUCTION_VOLUMES_REMOVED: 0")
    print("TEST_RESOURCE_CLEANUP: PASS")
    print("REPORT:", OUTPUT_REPORT)
    print("[SUCCESS] TASK-050-03-02")


if __name__ == "__main__":
    main()
