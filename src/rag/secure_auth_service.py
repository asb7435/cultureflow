import hashlib

from auth_service import (
    AuthService,
    AuthError,
    normalize_email
)

from mysql_client import transaction


MAX_FAILURES = 5

LOCK_MINUTES = 15

FAILURE_WINDOW_MINUTES = 15


def email_key(email):

    normalized = normalize_email(email)

    return hashlib.sha256(
        normalized.encode("utf-8")
    ).hexdigest()


class SecureAuthService(AuthService):

    def login(self, email, password):

        try:

            normalized = normalize_email(email)

            key = email_key(normalized)

        except AuthError:

            raise AuthError(
                "INVALID_CREDENTIALS"
            ) from None

        if (
            not isinstance(password, str)
            or not 1 <= len(password) <= 128
        ):

            raise AuthError(
                "INVALID_CREDENTIALS"
            )

        result = None

        failure = None

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    INSERT INTO auth_login_attempts (
                        email_key,
                        failed_count,
                        updated_at
                    )
                    VALUES (
                        %s, 0, UTC_TIMESTAMP(6)
                    )
                    ON DUPLICATE KEY UPDATE
                        email_key = email_key
                    """,
                    (key,)
                )

                cursor.execute(
                    """
                    SELECT
                        failed_count,
                        locked_until,
                        updated_at,
                        UTC_TIMESTAMP(6) AS now_utc
                    FROM auth_login_attempts
                    WHERE email_key = %s
                    FOR UPDATE
                    """,
                    (key,)
                )

                attempt = cursor.fetchone()

                now = attempt["now_utc"]

                locked_until = (
                    attempt["locked_until"]
                )

                if (
                    locked_until is not None
                    and locked_until > now
                ):

                    failure = "INVALID_CREDENTIALS"

                else:

                    failed_count = (
                        attempt["failed_count"]
                    )

                    elapsed = (
                        now - attempt["updated_at"]
                    ).total_seconds()

                    if (
                        locked_until is not None
                        or elapsed >=
                            FAILURE_WINDOW_MINUTES * 60
                    ):

                        failed_count = 0

                    try:

                        result = super().login(
                            normalized,
                            password
                        )

                    except AuthError as error:

                        if str(error) != (
                            "INVALID_CREDENTIALS"
                        ):
                            raise

                        failed_count += 1

                        if failed_count >= MAX_FAILURES:

                            cursor.execute(
                                """
                                UPDATE auth_login_attempts
                                SET
                                    failed_count = %s,
                                    locked_until =
                                        TIMESTAMPADD(
                                            MINUTE,
                                            %s,
                                            UTC_TIMESTAMP(6)
                                        ),
                                    updated_at =
                                        UTC_TIMESTAMP(6)
                                WHERE email_key = %s
                                """,
                                (
                                    failed_count,
                                    LOCK_MINUTES,
                                    key
                                )
                            )

                        else:

                            cursor.execute(
                                """
                                UPDATE auth_login_attempts
                                SET
                                    failed_count = %s,
                                    locked_until = NULL,
                                    updated_at =
                                        UTC_TIMESTAMP(6)
                                WHERE email_key = %s
                                """,
                                (failed_count, key)
                            )

                        failure = "INVALID_CREDENTIALS"

                    else:

                        cursor.execute(
                            """
                            DELETE FROM auth_login_attempts
                            WHERE email_key = %s
                            """,
                            (key,)
                        )

        # 실패 기록을 Commit한 이후에
        # 인증 실패 예외를 발생시킨다.

        if failure:

            raise AuthError(failure)

        return result
