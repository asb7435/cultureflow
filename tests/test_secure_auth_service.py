import sys
import secrets

from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, "src/rag")

from auth_service import AuthError

from mysql_client import transaction

from secure_auth_service import (
    SecureAuthService,
    email_key,
    MAX_FAILURES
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


def expect_failure(service, email, password):

    try:

        service.login(email, password)

    except AuthError as error:

        assert str(error) == (
            "INVALID_CREDENTIALS"
        )

        return

    raise AssertionError(
        "EXPECTED_LOGIN_FAILURE"
    )


def get_attempt(email):

    rows = query(
        """
        SELECT
            failed_count,
            locked_until
        FROM auth_login_attempts
        WHERE email_key = %s
        """,
        (email_key(email),)
    )

    return rows[0] if rows else None


def main():

    token = uuid4().hex[:16]

    name = "SEC_TEST_" + token

    email = token + "@example.invalid"

    missing_email = (
        "missing-" + email
    )

    password = secrets.token_urlsafe(24)

    service = SecureAuthService()

    user = None

    try:

        user = service.register(
            name,
            email,
            password
        )

        # TC01: 실패 기록 저장

        expect_failure(
            service,
            email,
            "wrong-password"
        )

        assert get_attempt(email)[
            "failed_count"
        ] == 1

        print(
            "[PASS] TC01 Persistent failure count"
        )

        # TC02: 로그인 성공 시 초기화

        authenticated = service.login(
            email,
            password
        )

        assert authenticated["user_id"] == (
            user["user_id"]
        )

        assert get_attempt(email) is None

        print("[PASS] TC02 Reset on success")

        # TC03: 5회 실패 시 잠금

        for _ in range(MAX_FAILURES):

            expect_failure(
                service,
                email,
                "wrong-password"
            )

        attempt = get_attempt(email)

        assert attempt["failed_count"] == (
            MAX_FAILURES
        )

        assert attempt["locked_until"] is not None

        print("[PASS] TC03 Lock after 5 failures")

        # TC04: 잠금 중 올바른 비밀번호도 거부

        expect_failure(
            service,
            email,
            password
        )

        assert get_attempt(email) == attempt

        print("[PASS] TC04 Locked account blocked")

        # TC05: 새 인스턴스에서도 잠금 유지

        another_service = SecureAuthService()

        expect_failure(
            another_service,
            email,
            password
        )

        print("[PASS] TC05 Persistent account lock")

        # TC06: 잠금 기간 종료 후 정상 로그인
        # 실제로 15분을 기다리지 않고
        # 테스트 데이터의 시간을 변경한다.

        execute(
            """
            UPDATE auth_login_attempts
            SET locked_until =
                TIMESTAMPADD(
                    SECOND,
                    -1,
                    UTC_TIMESTAMP(6)
                )
            WHERE email_key = %s
            """,
            (email_key(email),)
        )

        authenticated = service.login(
            email,
            password
        )

        assert authenticated["user_id"] == (
            user["user_id"]
        )

        assert get_attempt(email) is None

        print("[PASS] TC06 Expired lock recovery")

        # TC07: 존재하지 않는 계정도
        # 동일한 방식으로 실패 처리

        expect_failure(
            service,
            missing_email,
            password
        )

        assert get_attempt(missing_email)[
            "failed_count"
        ] == 1

        print("[PASS] TC07 Unknown account protection")

        # TC08: 이메일 대소문자 우회 방지

        expect_failure(
            service,
            email.upper(),
            "wrong-password"
        )

        expect_failure(
            service,
            email,
            "wrong-password"
        )

        assert get_attempt(email)[
            "failed_count"
        ] == 2

        print("[PASS] TC08 Normalized account key")

        # TC09: 실패 시간 범위 초기화

        execute(
            """
            UPDATE auth_login_attempts
            SET updated_at =
                TIMESTAMPADD(
                    MINUTE,
                    -16,
                    UTC_TIMESTAMP(6)
                )
            WHERE email_key = %s
            """,
            (email_key(email),)
        )

        expect_failure(
            service,
            email,
            "wrong-password"
        )

        assert get_attempt(email)[
            "failed_count"
        ] == 1

        print("[PASS] TC09 Failure window expiry")

        # TC10: 동시 요청 시 실패 횟수 누락 방지

        service.login(email, password)

        def concurrent_failure(_):

            expect_failure(
                SecureAuthService(),
                email,
                "wrong-password"
            )

        with ThreadPoolExecutor(
            max_workers=3
        ) as executor:

            list(
                executor.map(
                    concurrent_failure,
                    range(MAX_FAILURES)
                )
            )

        attempt = get_attempt(email)

        assert attempt["failed_count"] == (
            MAX_FAILURES
        )

        assert attempt["locked_until"] is not None

        print("[PASS] TC10 Concurrent login protection")

    finally:

        execute(
            """
            DELETE FROM auth_login_attempts
            WHERE email_key IN (%s, %s)
            """,
            (
                email_key(email),
                email_key(missing_email)
            )
        )

        if user:

            execute(
                """
                DELETE FROM users
                WHERE user_id = %s
                  AND user_name = %s
                """,
                (user["user_id"], name)
            )

        assert get_attempt(email) is None

        assert get_attempt(
            missing_email
        ) is None

        print("[PASS] Synthetic data cleanup")

    print("\n===== LOGIN SECURITY SUMMARY =====")

    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")

    print("FAILURE_TRACKING: PASS")
    print("ACCOUNT_LOCKOUT: PASS")
    print("LOCK_EXPIRATION: PASS")
    print("CONCURRENT_REQUESTS: PASS")
    print("ACCOUNT_KEY_NORMALIZATION: PASS")

    print("[SUCCESS] Login security validation")


if __name__ == "__main__":

    main()
