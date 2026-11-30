import sys
import json
import time
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "container_auth_e2e_report.json"
)

CONTAINER = "cultureflow-culturelink"

PROBE = r'''
import os
import json
import uuid
import secrets

from auth_service import (
    AuthService,
    AuthError,
    normalize_email,
    validate_password,
    verify_password
)

from secure_auth_service import (
    SecureAuthService,
    email_key
)

from mysql_client import get_connection

token = uuid.uuid4().hex

email = (
    "culturelink-e2e-"
    + token
    + "@example.invalid"
)

unknown_email = (
    "culturelink-unknown-"
    + token
    + "@example.invalid"
)

password = (
    "Aa9!"
    + secrets.token_urlsafe(12)
)

wrong_password = (
    "Bb8!"
    + secrets.token_urlsafe(12)
)

name = "E2E 테스트"

auth = AuthService()
secure = SecureAuthService()

results = []

user_id = None
stored_hash = None


def test(name, function):

    try:

        details = function()

        results.append({
            "name": name,
            "status": "PASS",
            "details": details or {}
        })

        return True

    except Exception as error:

        results.append({
            "name": name,
            "status": "FAIL",
            "error_type": type(error).__name__
        })

        return False


def expect_auth_error(function):

    try:
        function()

    except AuthError:
        return True

    raise AssertionError(
        "AUTH_ERROR_EXPECTED"
    )


def query(sql, parameters=()):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                sql, parameters
            )

            return cursor.fetchall()

    finally:

        connection.close()


def get_columns(table):

    allowed = {
        "auth_accounts",
        "auth_login_attempts"
    }

    assert table in allowed

    rows = query(
        """
        SELECT COLUMN_NAME AS column_name
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = %s
        """,
        (table,)
    )

    return {
        row["column_name"]
        for row in rows
    }


def check_register():

    global user_id

    auth.register(
        name=name,
        email=email,
        password=password
    )

    rows = query(
        """
        SELECT user_id
        FROM auth_accounts
        WHERE email = %s
        """,
        (email,)
    )

    assert len(rows) == 1

    user_id = int(
        rows[0]["user_id"]
    )

    assert user_id > 0

    return {
        "test_user_created": True
    }


def check_normalization():

    assert normalize_email(
        "  " + email.upper() + "  "
    ) == email

    return {
        "email_normalized": True
    }


def check_duplicate():

    assert user_id is not None

    expect_auth_error(
        lambda: auth.register(
            name=name,
            email=email.upper(),
            password=password
        )
    )

    rows = query(
        """
        SELECT COUNT(*) AS count_rows
        FROM auth_accounts
        WHERE email = %s
        """,
        (email,)
    )

    assert rows[0]["count_rows"] == 1

    return {
        "duplicate_blocked": True
    }


def check_password_validation():

    for invalid in (
        "",
        "short",
        "a" * 21
    ):

        expect_auth_error(
            lambda value=invalid:
                validate_password(value)
        )

    validate_password("a" * 8)
    validate_password(password)

    return {
        "invalid_passwords_rejected": 3
    }


def check_password_hash():

    global stored_hash

    columns = get_columns(
        "auth_accounts"
    )

    assert "password_hash" in columns

    rows = query(
        """
        SELECT password_hash
        FROM auth_accounts
        WHERE email = %s
        """,
        (email,)
    )

    assert len(rows) == 1

    stored_hash = rows[0][
        "password_hash"
    ]

    assert isinstance(stored_hash, str)

    assert stored_hash.startswith(
        "$argon2id$"
    )

    assert stored_hash != password

    assert verify_password(
        stored_hash, password
    )

    assert not verify_password(
        stored_hash, wrong_password
    )

    return {
        "algorithm": "Argon2id",
        "plaintext_password_stored": False,
        "valid_password_verified": True,
        "wrong_password_rejected": True
    }


def check_login():

    result = secure.login(
        email=email,
        password=password
    )

    assert result is not None

    assert isinstance(result, dict)

    assert int(
        result["user_id"]
    ) == user_id

    assert "password_hash" not in result

    assert "password" not in result

    return {
        "authenticated": True,
        "password_exposed": False
    }


def check_wrong_password():

    expect_auth_error(
        lambda: secure.login(
            email=email,
            password=wrong_password
        )
    )

    return {
        "invalid_credentials_rejected": True
    }


def check_unknown_account():

    expect_auth_error(
        lambda: secure.login(
            email=unknown_email,
            password=password
        )
    )

    return {
        "unknown_account_rejected": True
    }


def check_rate_limit():

    # One failed attempt has already occurred.
    # Add four more failed attempts.

    for _ in range(4):

        expect_auth_error(
            lambda: secure.login(
                email=email,
                password=wrong_password
            )
        )

    # Correct credentials must also be rejected
    # while the account is temporarily limited.

    expect_auth_error(
        lambda: secure.login(
            email=email,
            password=password
        )
    )

    return {
        "failed_attempts": 5,
        "correct_password_blocked_after_limit": True
    }


def check_user_lookup():

    result = auth.get_user(user_id)

    assert isinstance(result, dict)

    assert int(
        result["user_id"]
    ) == user_id

    assert "password_hash" not in result

    assert "password" not in result

    return {
        "user_lookup_verified": True,
        "sensitive_fields_exposed": False
    }


def cleanup():

    connection = get_connection()

    deleted_users = 0

    try:

        with connection.cursor() as cursor:

            # Recover the exact test identity even if
            # a previous assertion failed.

            cursor.execute(
                """
                SELECT user_id
                FROM auth_accounts
                WHERE email = %s
                """,
                (email,)
            )

            rows = cursor.fetchall()

            test_ids = [
                int(row["user_id"])
                for row in rows
            ]

            assert len(test_ids) <= 1

            for test_id in test_ids:

                # Delete only records belonging to
                # the newly generated test account.

                cursor.execute(
                    """
                    DELETE FROM auth_accounts
                    WHERE user_id = %s
                      AND email = %s
                    """,
                    (test_id, email)
                )

                cursor.execute(
                    """
                    DELETE FROM users
                    WHERE user_id = %s
                    """,
                    (test_id,)
                )

                deleted_users += cursor.rowcount

            # Resolve the actual login-attempt key
            # column without printing any key values.

            cursor.execute(
                """
                SELECT COLUMN_NAME AS column_name
                FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'auth_login_attempts'
                """
            )

            columns = {
                row["column_name"]
                for row in cursor.fetchall()
            }

            supported = [
                column
                for column in (
                    "email_key",
                    "email_hash",
                    "email"
                )
                if column in columns
            ]

            assert supported, (
                "LOGIN_ATTEMPT_KEY_UNRECOGNIZED"
            )

            column = supported[0]

            keys = (
                (email, unknown_email)
                if column == "email"
                else (
                    email_key(email),
                    email_key(unknown_email)
                )
            )

            cursor.execute(
                "DELETE FROM auth_login_attempts "
                f"WHERE `{column}` IN (%s, %s)",
                keys
            )

            cursor.execute(
                "SELECT COUNT(*) AS remaining "
                "FROM auth_login_attempts "
                f"WHERE `{column}` IN (%s, %s)",
                keys
            )

            assert cursor.fetchone()[
                "remaining"
            ] == 0

            cursor.execute(
                """
                SELECT COUNT(*) AS remaining
                FROM auth_accounts
                WHERE email = %s
                """,
                (email,)
            )

            assert cursor.fetchone()[
                "remaining"
            ] == 0

            for test_id in test_ids:

                cursor.execute(
                    """
                    SELECT COUNT(*) AS remaining
                    FROM users
                    WHERE user_id = %s
                    """,
                    (test_id,)
                )

                assert cursor.fetchone()[
                    "remaining"
                ] == 0

        connection.commit()

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()

    return {
        "deleted_test_users": deleted_users,
        "test_accounts_remaining": 0,
        "test_login_attempts_remaining": 0
    }


assert os.getuid() == 10001

try:

    checks = [
        ("TC01 Registration", check_register),
        ("TC02 Email normalization", check_normalization),
        ("TC03 Duplicate registration", check_duplicate),
        ("TC04 Password validation", check_password_validation),
        ("TC05 Argon2id password hashing", check_password_hash),
        ("TC06 Secure login", check_login),
        ("TC07 Wrong password rejection", check_wrong_password),
        ("TC08 Unknown account rejection", check_unknown_account),
        ("TC09 Login rate limiting", check_rate_limit),
        ("TC10 User lookup", check_user_lookup)
    ]

    for label, function in checks:

        test(label, function)

finally:

    test(
        "TC11 Test data cleanup",
        cleanup
    )

print(
    "FINAL_RESULT:",
    json.dumps(
        {
            "results": results,
            "runtime_uid": os.getuid()
        },
        ensure_ascii=False
    ),
    flush=True
)
'''


def main():

    started = time.monotonic()

    print("===== CONTAINER AUTH E2E =====")

    evidence = json.loads(
        (
            REPORT_DIR
            / "temporal_v2_deployment_report.json"
        ).read_text(encoding="utf-8")
    )

    assert evidence["status"] == "PASS"

    before = deployment.inspect_runtime()

    info = deployment.inspect_container(
        CONTAINER
    )

    assert (
        info["Id"]
        == evidence["new_container_id"]
    )

    assert (
        info["Image"]
        == evidence["new_image_id"]
    )

    print("[PASS] Updated deployment identity")

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", PROBE
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180
    )

    lines = [
        line
        for line in process.stdout.splitlines()
        if line.startswith("FINAL_RESULT:")
    ]

    if process.returncode != 0 or not lines:

        print(
            "PROCESS_EXIT_CODE:",
            process.returncode
        )

        raise SystemExit(
            "AUTH_PROBE_INCOMPLETE"
        )

    live = json.loads(
        lines[-1].split(
            "FINAL_RESULT:", 1
        )[1]
    )

    results = live["results"]

    after = deployment.inspect_runtime()

    current = deployment.inspect_container(
        CONTAINER
    )

    stable = (
        before == after
        and current["State"]["Running"]
        and not current["State"]["OOMKilled"]
        and current["State"]["Health"]["Status"]
        == "healthy"
    )

    results.append({
        "name": "TC12 Container stability",
        "status": (
            "PASS" if stable else "FAIL"
        )
    })

    print("\n===== AUTH TEST RESULTS =====")

    for row in results:

        print(
            f'[{row["status"]}]',
            row["name"],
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

    failed = len(results) - passed

    status = (
        "PASS"
        if passed == 12 and failed == 0
        else "REVIEW_REQUIRED"
    )

    cleanup_verified = any(
        row["name"]
        == "TC11 Test data cleanup"
        and row["status"] == "PASS"
        for row in results
    )

    report = {
        "task": "TASK-052-06-C",
        "status": status,
        "scope": "LIVE_CONTAINER_AUTH",
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "container_id": current["Id"],
        "image_id": current["Image"],
        "results": results,
        "test_data_cleanup_verified":
            cleanup_verified,
        "database_modified": True,
        "synthetic_test_data_only": True,
        "passwords_logged": False,
        "image_rebuilt": False,
        "infrastructure_unchanged":
            before == after,
        "container_oom_killed":
            current["State"]["OOMKilled"],
        "browser_ui_verified": False,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    temporary = REPORT.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)

    print("\n===== CONTAINER AUTH E2E SUMMARY =====")

    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("PASSWORDS_LOGGED: False")
    print("SYNTHETIC_TEST_DATA_ONLY: True")
    print("TEST_DATA_CLEANUP:", cleanup_verified)
    print("IMAGE_REBUILT: False")
    print("INFRASTRUCTURE_UNCHANGED:", before == after)
    print("OOM_KILLED:", current["State"]["OOMKilled"])
    print("REPORT:", REPORT)

    if status != "PASS":

        raise SystemExit(
            "AUTH_E2E_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-06-C")


if __name__ == "__main__":
    main()
