import sys
import time
import secrets

from uuid import uuid4

sys.path.insert(0, "src/rag")

from mysql_client import transaction

from auth_service import (
    AuthService,
    AuthError,
    PASSWORD_HASHER,
    validate_password
)


def expect_error(
    function,
    expected_code
):

    try:

        function()

    except AuthError as error:

        assert str(error) == expected_code

        return

    raise AssertionError(
        "EXPECTED_ERROR_NOT_RAISED"
    )


def query(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)

            return cursor.fetchall()


def execute(sql, params=()):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql, params)


def cleanup(test_name, email):

    with transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                DELETE u
                FROM users u
                INNER JOIN auth_accounts a
                    ON u.user_id = a.user_id
                WHERE a.email = %s
                  AND u.user_name = %s
                """,
                (email, test_name)
            )


def wait_for_mysql():

    for attempt in range(15):

        try:

            rows = query("SELECT 1 AS ok")

            assert rows[0]["ok"] == 1

            return

        except Exception:

            if attempt == 14:
                raise

            time.sleep(2)


def main():

    service = AuthService()

    token = uuid4().hex[:16]

    test_name = "AUTH_TEST_" + token

    email = (
        token + "@example.invalid"
    )

    password = secrets.token_urlsafe(12)

    try:

        # TC01: 실제 MySQL 연결

        wait_for_mysql()

        print("[PASS] TC01 MySQL connection")

        # TC02: 입력값 검증

        expect_error(
            lambda: service.register(
                test_name,
                "invalid-email",
                password
            ),
            "INVALID_EMAIL"
        )

        expect_error(
            lambda: service.register(
                test_name,
                email,
                "short"
            ),
            "INVALID_PASSWORD"
        )

        print("[PASS] TC02 Input validation")

        # TC03: 회원가입

        user = service.register(
            test_name,
            email.upper(),
            password
        )

        user_id = user["user_id"]

        assert user["email"] == email

        assert user_id > 0

        assert "password_hash" not in user

        assert "password" not in user

        print("[PASS] TC03 User registration")

        # TC04: Argon2id 저장 검증

        rows = query(
            """
            SELECT password_hash
            FROM auth_accounts
            WHERE user_id = %s
            """,
            (user_id,)
        )

        stored = rows[0]["password_hash"]

        assert stored != password

        assert stored.startswith("$argon2id$")

        assert PASSWORD_HASHER.verify(
            stored,
            password
        )

        print("[PASS] TC04 Argon2id hashing")

        # TC05: 중복 이메일 및 Rollback 검증

        before = query(
            """
            SELECT COUNT(*) AS cnt
            FROM users
            WHERE user_name = %s
            """,
            (test_name,)
        )[0]["cnt"]

        expect_error(
            lambda: service.register(
                test_name,
                email,
                password
            ),
            "EMAIL_ALREADY_REGISTERED"
        )

        after = query(
            """
            SELECT COUNT(*) AS cnt
            FROM users
            WHERE user_name = %s
            """,
            (test_name,)
        )[0]["cnt"]

        assert before == after == 1

        print(
            "[PASS] TC05 Duplicate email rollback"
        )

        # TC06: 정상 로그인

        logged_in = service.login(
            email,
            password
        )

        assert logged_in["user_id"] == user_id

        assert logged_in["user_name"] == test_name

        rows = query(
            """
            SELECT last_login_at
            FROM auth_accounts
            WHERE user_id = %s
            """,
            (user_id,)
        )

        assert rows[0]["last_login_at"] is not None

        print("[PASS] TC06 Login and timestamp")

        # TC07: 잘못된 비밀번호

        expect_error(
            lambda: service.login(
                email,
                "wrong-password"
            ),
            "INVALID_CREDENTIALS"
        )

        print("[PASS] TC07 Wrong password")

        # TC08: 존재하지 않는 계정

        expect_error(
            lambda: service.login(
                "missing-" + email,
                password
            ),
            "INVALID_CREDENTIALS"
        )

        print("[PASS] TC08 Unknown account")

        # TC09: 비활성 계정 접근 차단

        execute(
            """
            UPDATE users
            SET is_active = FALSE
            WHERE user_id = %s
            """,
            (user_id,)
        )

        expect_error(
            lambda: service.login(
                email,
                password
            ),
            "INVALID_CREDENTIALS"
        )

        assert service.get_user(user_id) is None

        execute(
            """
            UPDATE users
            SET is_active = TRUE
            WHERE user_id = %s
            """,
            (user_id,)
        )

        print("[PASS] TC09 Inactive account")

        # TC10: SQL Injection 입력 처리

        expect_error(
            lambda: service.login(
                "' OR 1=1 --",
                password
            ),
            "INVALID_CREDENTIALS"
        )

        print("[PASS] TC10 Injection input")

        # TC11: 인증 사용자 조회

        profile = service.get_user(user_id)

        assert profile["user_id"] == user_id

        assert profile["email"] == email

        assert "password_hash" not in profile

        assert service.get_user(0) is None

        print("[PASS] TC11 Authenticated profile")

        for length in (8, 20):
            assert len(validate_password("a" * length)) == length
        for length in (7, 21):
            expect_error(
                lambda: validate_password("a" * length),
                "INVALID_PASSWORD",
            )
        legacy_password = secrets.token_urlsafe(24)
        execute(
            "UPDATE auth_accounts SET password_hash = %s WHERE user_id = %s",
            (PASSWORD_HASHER.hash(legacy_password), user_id),
        )
        assert service.login(email, legacy_password)["user_id"] == user_id
        print("[PASS] TC12 Signup password bounds and legacy login")

    finally:

        cleanup(test_name, email)

        remaining = query(
            """
            SELECT COUNT(*) AS cnt
            FROM auth_accounts
            WHERE email = %s
            """,
            (email,)
        )

        assert remaining[0]["cnt"] == 0

        print("[PASS] Synthetic account cleanup")

    print("\n===== AUTH SERVICE SUMMARY =====")

    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("MYSQL_CONNECTION: PASS")
    print("PASSWORD_HASHING: PASS")
    print("REGISTRATION: PASS")
    print("TRANSACTION_ROLLBACK: PASS")
    print("LOGIN: PASS")
    print("INACTIVE_ACCOUNT_BLOCK: PASS")
    print("TEST_ACCOUNT_CLEANUP: PASS")
    print("[SUCCESS] Authentication backend")


if __name__ == "__main__":

    main()
