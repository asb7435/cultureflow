import sys
import os
import json
import uuid
import sqlite3
import hashlib
import zipfile
import tempfile
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "tests")
)

import test_catalog_backup as original


CATALOG = "cultureflow-iceberg-rest"
SPARK = "cultureflow-spark"

ADAPTER_JAR = (
    "/usr/lib/iceberg-rest/"
    "iceberg-rest-adapter.jar"
)

JAVA_SOURCE = (
    ROOT
    / "scripts/backup/CatalogOnlineBackup.java"
)

REPORT_PATH = (
    ROOT
    / "docs/profiling/catalog_backup_report.json"
)


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        print(result.stdout)
        print(result.stderr)

        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:4])
        )

    return result.stdout.strip()


def cleanup(container, path):

    result = subprocess.run(
        [
            "docker", "exec",
            container,
            "rm", "-rf", path
        ],
        capture_output=True,
        text=True,
        timeout=30
    )

    if result.returncode != 0:

        print(
            "[WARNING] Temporary directory "
            "cleanup failed:",
            container
        )


def inspect(container):

    return json.loads(
        run(
            "docker",
            "inspect",
            container
        )
    )[0]


def file_sha256(path):

    digest = hashlib.sha256()

    with path.open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):

            digest.update(chunk)

    return digest.hexdigest()


def main():

    started = datetime.now(
        ZoneInfo("Asia/Seoul")
    )

    token = uuid.uuid4().hex

    spark_temp = (
        "/tmp/cultureflow-backup-" + token
    )

    catalog_temp = (
        "/tmp/cultureflow-backup-" + token
    )

    backup_dir = (
        ROOT
        / "data/backups/catalog"
        / started.strftime(
            "%Y%m%d_%H%M%S_%f"
        )
    )

    backup_dir.mkdir(
        parents=True,
        mode=0o700
    )

    backup_path = (
        backup_dir / "catalog.sqlite"
    )

    manifest_path = (
        backup_dir / "catalog_manifest.json"
    )

    print("===== JDBC CATALOG BACKUP =====")

    # TC01: 기존 Catalog 및 SQLite 파일 확인

    catalog_before = inspect(CATALOG)

    assert catalog_before["State"]["Running"]

    database_path = (
        original.resolve_database_path(
            catalog_before
        )
    )

    print(
        "SOURCE_DATABASE:",
        database_path
    )

    print("[PASS] TC01 Source catalog available")

    # TC02: 기존 Spark JDK 사용 가능 여부

    javac_version = run(
        "docker", "run",
        "--rm",
        "--network", "none",
        "eclipse-temurin:17-jdk-jammy",
        "javac", "-version"
    )

    print(
        "DEDICATED_JAVAC:",
        javac_version
    )

    print("[PASS] TC02 Java compiler available")

    # TC03: Adapter JAR에 SQLite JDBC 클래스 확인
    # JAR는 임시 호스트 디렉터리에만 복사한다.

    with tempfile.TemporaryDirectory() as directory:

        local_temp = Path(directory)

        jar_path = (
            local_temp / "adapter.jar"
        )

        run(
            "docker", "cp",
            f"{CATALOG}:{ADAPTER_JAR}",
            str(jar_path)
        )

        with zipfile.ZipFile(jar_path) as archive:

            names = set(
                archive.namelist()
            )

            assert (
                "org/sqlite/JDBC.class"
                in names
            ), "SQLITE_JDBC_CLASS_NOT_FOUND"

        print(
            "[PASS] TC03 SQLite JDBC driver available"
        )

        try:

            # TC04: Spark에서 Java 17 호환 컴파일

            class_path = (
                local_temp
                / "CatalogOnlineBackup.class"
            )

            compile_dir = (
                local_temp / "compile"
            )

            compile_dir.mkdir(mode=0o700)

            source_copy = (
                compile_dir
                / "CatalogOnlineBackup.java"
            )

            source_copy.write_bytes(
                JAVA_SOURCE.read_bytes()
            )

            run(
                "docker", "run",
                "--rm",
                "--network", "none",
                "--memory", "512m",
                "--cpus", "1.0",
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "--mount",
                f"type=bind,source={compile_dir},target=/work",
                "--workdir", "/work",
                "eclipse-temurin:17-jdk-jammy",
                "javac",
                "--release", "17",
                "-d", "/work",
                "/work/CatalogOnlineBackup.java",
                timeout=180
            )

            class_path.write_bytes(
                (
                    compile_dir
                    / "CatalogOnlineBackup.class"
                ).read_bytes()
            )

            assert class_path.is_file()

            print(
                "[PASS] TC04 Java 17 compilation"
            )

            # TC05: Catalog 전용 임시 실행 디렉터리

            run(
                "docker", "exec",
                CATALOG,
                "mkdir", "-m", "700",
                catalog_temp
            )

            run(
                "docker", "cp",
                str(class_path),
                f"{CATALOG}:{catalog_temp}/"
            )

            run(
                "docker", "exec",
                CATALOG,
                "chmod", "644",
                catalog_temp
                + "/CatalogOnlineBackup.class"
            )

            print(
                "[PASS] TC05 Backup class deployed"
            )

            # TC06: 백업 직전 REST Manifest 확보

            manifest_before = (
                original.catalog_manifest()
            )

            assert manifest_before["tables"]

            print(
                "SOURCE_TABLES:",
                len(manifest_before["tables"])
            )

            print(
                "[PASS] TC06 Source manifest captured"
            )

            # TC07: JDBC Online Backup

            destination = (
                catalog_temp
                + "/catalog.sqlite"
            )

            output = run(
                "docker", "exec",
                CATALOG,
                "java",
                "-cp",
                f"{catalog_temp}:{ADAPTER_JAR}",
                "CatalogOnlineBackup",
                database_path,
                destination,
                timeout=180
            )

            print(output)

            assert (
                "[SUCCESS] JDBC online backup"
                in output.splitlines()
            )

            run(
                "docker", "cp",
                f"{CATALOG}:{destination}",
                str(backup_path)
            )

            os.chmod(
                backup_path,
                0o600
            )

            assert (
                backup_path.stat().st_size > 0
            )

            print(
                "[PASS] TC07 JDBC online backup"
            )

            # TC08: Catalog 원천 안정성

            manifest_after = (
                original.catalog_manifest()
            )

            assert (
                manifest_before
                == manifest_after
            ), "CATALOG_CHANGED_DURING_BACKUP"

            manifest_path.write_text(
                json.dumps(
                    manifest_after,
                    ensure_ascii=False,
                    indent=2
                ),
                encoding="utf-8"
            )

            print(
                "[PASS] TC08 Source catalog stability"
            )

            # TC09: SQLite 무결성 및 등록 정보 비교

            verification = (
                original.verify_backup(
                    backup_path,
                    manifest_after
                )
            )

            assert verification[
                "metadata_mismatches"
            ] == 0

            print(
                "[PASS] TC09 Backup integrity"
            )

            print(
                json.dumps(
                    verification,
                    ensure_ascii=False
                )
            )

            # TC10: Namespace 등록 정보 조사

            uri = (
                backup_path.as_uri()
                + "?mode=ro"
            )

            with sqlite3.connect(
                uri,
                uri=True
            ) as connection:

                properties_exists = (
                    connection.execute(
                        """
                        SELECT COUNT(*)
                        FROM sqlite_master
                        WHERE type = 'table'
                        AND name =
                            'iceberg_namespace_properties'
                        """
                    ).fetchone()[0]
                )

                assert properties_exists == 1

                namespace_rows = (
                    connection.execute(
                        """
                        SELECT DISTINCT namespace
                        FROM iceberg_namespace_properties
                        """
                    ).fetchall()
                )

                table_namespaces = (
                    connection.execute(
                        """
                        SELECT DISTINCT table_namespace
                        FROM iceberg_tables
                        """
                    ).fetchall()
                )

            actual_namespaces = {
                row[0]
                for row in (
                    namespace_rows
                    + table_namespaces
                )
                if row[0]
            }

            expected_namespaces = {
                ".".join(namespace)
                for namespace in
                manifest_after["namespaces"]
            }

            assert (
                actual_namespaces
                == expected_namespaces
            ), "NAMESPACE_BACKUP_MISMATCH"

            print(
                "[PASS] TC10 Namespace reconciliation"
            )

            print(
                "NAMESPACES:",
                sorted(actual_namespaces)
            )

            # TC11: SHA-256 및 백업 권한 검증

            digest = file_sha256(
                backup_path
            )

            checksum_path = (
                backup_dir / "catalog.sha256"
            )

            checksum_path.write_text(
                f"{digest}  catalog.sqlite\n",
                encoding="utf-8"
            )

            assert (
                backup_path.stat().st_mode
                & 0o777
            ) == 0o600

            assert file_sha256(
                backup_path
            ) == digest

            print(
                "[PASS] TC11 Backup checksum"
            )

            # TC12: 기존 Catalog 재시작 여부 확인

            catalog_after = inspect(CATALOG)

            assert (
                catalog_before["Id"]
                == catalog_after["Id"]
            )

            assert (
                catalog_before["State"]["StartedAt"]
                == catalog_after["State"]["StartedAt"]
            )

            assert catalog_after["State"]["Running"]

            print(
                "[PASS] TC12 Catalog container preserved"
            )

        finally:

            cleanup(
                CATALOG,
                catalog_temp
            )

    report = {
        "task": "TASK-050-03-01",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "database_path": database_path,
        "catalog_file_mounted": False,
        "backup_tool": "SQLITE_JDBC_VACUUM_INTO",
        "backup_path": str(
            backup_path.relative_to(ROOT)
        ),
        "backup_bytes": (
            backup_path.stat().st_size
        ),
        "backup_sha256": digest,
        "manifest_path": str(
            manifest_path.relative_to(ROOT)
        ),
        "verification": verification,
        "namespace_count": len(
            actual_namespaces
        ),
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

    print("\n===== JDBC BACKUP SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")

    print(
        "BACKUP_METHOD:",
        report["backup_tool"]
    )

    print(
        "BACKUP_BYTES:",
        report["backup_bytes"]
    )

    print(
        "REGISTERED_TABLES:",
        verification["registered_tables"]
    )

    print(
        "NAMESPACES:",
        len(actual_namespaces)
    )

    print(
        "METADATA_MISMATCHES:",
        verification["metadata_mismatches"]
    )

    print("SQLITE_INTEGRITY: PASS")
    print("SHA256:", digest)
    print("CATALOG_RESTARTED: 0")
    print("CATALOG_RECREATED: 0")
    print("BACKUP:", backup_path)
    print("REPORT:", REPORT_PATH)

    print("[SUCCESS] TASK-050-03-01")


if __name__ == "__main__":
    main()
