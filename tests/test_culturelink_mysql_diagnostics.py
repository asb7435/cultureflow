import json
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

REPORT = (
    ROOT
    / "docs/profiling/culturelink_mysql_diagnostics_report.json"
)

CONTAINER = "cultureflow-culturelink"

PROBE = r'''
import os
import json
import socket

results = []
connection = None

EXPECTED_TABLES = {
    "users",
    "auth_accounts",
    "conversations",
    "chat_messages",
    "favorites",
    "user_events",
    "auth_login_attempts"
}


def probe(name, function):

    try:
        details = function()

        results.append({
            "check": name,
            "status": "PASS",
            "details": details
        })

        return True

    except Exception as error:

        results.append({
            "check": name,
            "status": "FAIL",
            "error_type": type(error).__name__
        })

        return False


def check_environment():

    host = os.environ.get(
        "CULTURELINK_MYSQL_HOST"
    )

    port = os.environ.get(
        "CULTURELINK_MYSQL_PORT"
    )

    password_present = bool(
        os.environ.get(
            "CDC_MYSQL_APP_PASSWORD"
        )
    )

    assert host == "mysql"
    assert port == "3306"
    assert password_present

    return {
        "host": host,
        "port": port,
        "password_configured": password_present
    }


def check_dns():

    addresses = socket.getaddrinfo(
        "mysql",
        3306,
        type=socket.SOCK_STREAM
    )

    assert addresses

    return {
        "dns_resolved": True
    }


def check_tcp():

    with socket.create_connection(
        ("mysql", 3306),
        timeout=5
    ):
        pass

    return {
        "tcp_connected": True
    }


def check_connection():

    global connection

    from mysql_client import get_connection

    connection = get_connection()

    assert connection is not None

    return {
        "authenticated": True,
        "connection_type":
            type(connection).__name__
    }


def check_sql():

    assert connection is not None

    with connection.cursor() as cursor:

        cursor.execute(
            "SELECT 1 AS health_check"
        )

        row = cursor.fetchone()

    if isinstance(row, dict):

        value = row.get("health_check")

    elif isinstance(row, (list, tuple)):

        value = row[0]

    else:

        raise TypeError(
            "UNEXPECTED_CURSOR_RESULT"
        )

    assert int(value) == 1

    return {
        "sql_verified": True,
        "cursor_result_type":
            type(row).__name__,
        "returned_value_type":
            type(value).__name__
    }


def check_database():

    assert connection is not None

    with connection.cursor() as cursor:

        cursor.execute(
            "SELECT DATABASE() AS database_name"
        )

        row = cursor.fetchone()

    database = (
        row["database_name"]
        if isinstance(row, dict)
        else row[0]
    )

    assert database == "cultureflow_app"

    return {
        "database_verified": True,
        "database_name": database
    }


def check_tables():

    assert connection is not None

    with connection.cursor() as cursor:

        cursor.execute(
            """
            SELECT TABLE_NAME AS table_name
            FROM information_schema.tables
            WHERE table_schema = 'cultureflow_app'
            ORDER BY TABLE_NAME
            """
        )

        rows = cursor.fetchall()

    actual = {
        row["table_name"]
        if isinstance(row, dict)
        else row[0]
        for row in rows
    }

    missing = EXPECTED_TABLES - actual

    return {
        "expected_table_count":
            len(EXPECTED_TABLES),

        "actual_table_count":
            len(actual),

        "matched_table_count":
            len(EXPECTED_TABLES & actual),

        "actual_tables":
            sorted(actual),

        "missing_tables":
            sorted(missing),

        "additional_tables":
            sorted(actual - EXPECTED_TABLES)
    }


try:

    probe(
        "TC01_ENVIRONMENT",
        check_environment
    )

    probe(
        "TC02_DNS",
        check_dns
    )

    probe(
        "TC03_TCP",
        check_tcp
    )

    connected = probe(
        "TC04_AUTHENTICATION",
        check_connection
    )

    if connected:

        probe(
            "TC05_SQL",
            check_sql
        )

        probe(
            "TC06_DATABASE",
            check_database
        )

        probe(
            "TC07_TABLE_INVENTORY",
            check_tables
        )

        inventory = next(
            (
                item["details"]
                for item in results
                if item["check"]
                == "TC07_TABLE_INVENTORY"
                and item["status"] == "PASS"
            ),
            None
        )

        if inventory is not None:

            results.append({
                "check": "TC08_TABLE_COVERAGE",
                "status": (
                    "PASS"
                    if not inventory["missing_tables"]
                    else "FAIL"
                ),
                "details": {
                    "missing_tables":
                        inventory["missing_tables"]
                }
            })

finally:

    if connection is not None:

        connection.close()

print(
    json.dumps(results),
    flush=True
)
'''


def main():

    print("===== CULTURELINK MYSQL DIAGNOSTICS =====")

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-c", PROBE
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    if process.returncode != 0:

        raise RuntimeError(
            "DIAGNOSTIC_EXECUTION_FAILED"
        )

    results = json.loads(
        process.stdout.splitlines()[-1]
    )

    for row in results:

        print(
            f'[{row["status"]}]',
            row["check"],
            "|",
            json.dumps(
                row.get(
                    "details",
                    {
                        "error_type":
                            row.get("error_type")
                    }
                ),
                ensure_ascii=False
            )
        )

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = sum(
        row["status"] == "FAIL"
        for row in results
    )

    status = (
        "PASS"
        if passed == 8 and failed == 0
        else "REVIEW_REQUIRED"
    )

    report = {
        "task": "TASK-052-05-A",
        "status": status,
        "expected_checks": 8,
        "executed_checks": len(results),
        "passed": passed,
        "failed": failed,
        "checks": results,
        "database_modified": False,
        "credentials_changed": False,
        "image_rebuilt": False,
        "containers_restarted": 0,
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

    print("\n===== MYSQL DIAGNOSTIC SUMMARY =====")

    print("DIAGNOSTIC_STATUS:", status)
    print("EXPECTED_CHECKS: 8")
    print("EXECUTED_CHECKS:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("DATABASE_MODIFIED: False")
    print("IMAGE_REBUILT: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)

    print(
        "[SUCCESS] TASK-052-05-A DIAGNOSTICS COMPLETED"
    )


if __name__ == "__main__":
    main()
