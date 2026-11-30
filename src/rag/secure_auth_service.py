import hashlib
import logging
import os
import secrets
import smtplib
import ssl
from email.message import EmailMessage
from urllib.parse import urlencode

from auth_service import (
    AuthService,
    AuthError,
    normalize_email,
    PASSWORD_HASHER,
)

from mysql_client import transaction


MAX_FAILURES = 5

LOCK_MINUTES = 15

FAILURE_WINDOW_MINUTES = 15
LOGGER = logging.getLogger(__name__)


def email_key(email):

    normalized = normalize_email(email)

    return hashlib.sha256(
        normalized.encode("utf-8")
    ).hexdigest()


class SecureAuthService(AuthService):

    def request_password_reset(self, email):
        """계정 유무를 공개하지 않고 일회용 재설정 링크를 요청한다."""
        try:
            normalized = normalize_email(email)
        except AuthError:
            return

        host = os.getenv("CULTURELINK_SMTP_HOST", "").strip()
        username = os.getenv("CULTURELINK_SMTP_USERNAME", "").strip()
        password = os.getenv("CULTURELINK_SMTP_PASSWORD", "")
        sender = os.getenv("CULTURELINK_SMTP_FROM", "").strip()
        public_url = os.getenv("CULTURELINK_PUBLIC_URL", "").strip().rstrip("/")
        if not all((host, username, password, sender, public_url)):
            raise AuthError("PASSWORD_RESET_NOT_CONFIGURED")

        key = email_key(normalized)
        raw_token = secrets.token_urlsafe(32)
        token_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
        send_to = None

        with transaction() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """SELECT user_id FROM auth_accounts WHERE email = %s""",
                    (normalized,),
                )
                account = cursor.fetchone()
                cursor.execute(
                    """DELETE FROM auth_password_resets
                       WHERE requested_at < TIMESTAMPADD(DAY, -1, UTC_TIMESTAMP(6))"""
                )
                cursor.execute(
                    """INSERT IGNORE INTO auth_password_resets
                           (email_key, user_id, token_hash, requested_at, expires_at, used_at)
                       VALUES (%s, NULL, NULL,
                               TIMESTAMPADD(SECOND, -61, UTC_TIMESTAMP(6)),
                               UTC_TIMESTAMP(6), NULL)""",
                    (key,),
                )
                cursor.execute(
                    """SELECT requested_at, UTC_TIMESTAMP(6) AS now_utc
                       FROM auth_password_resets
                       WHERE email_key = %s FOR UPDATE""",
                    (key,),
                )
                prior = cursor.fetchone()
                if prior and (prior["now_utc"] - prior["requested_at"]).total_seconds() < 60:
                    return

                if account:
                    cursor.execute(
                        """INSERT INTO auth_password_resets
                               (email_key, user_id, token_hash, requested_at, expires_at, used_at)
                           VALUES (%s, %s, %s, UTC_TIMESTAMP(6),
                                   TIMESTAMPADD(MINUTE, 30, UTC_TIMESTAMP(6)), NULL)
                           ON DUPLICATE KEY UPDATE
                               user_id = VALUES(user_id),
                               token_hash = VALUES(token_hash),
                               requested_at = UTC_TIMESTAMP(6),
                               expires_at = TIMESTAMPADD(MINUTE, 30, UTC_TIMESTAMP(6)),
                               used_at = NULL""",
                        (key, account["user_id"], token_hash),
                    )
                    send_to = account.get("email", normalized)
                else:
                    cursor.execute(
                        """INSERT INTO auth_password_resets
                               (email_key, user_id, token_hash, requested_at, expires_at, used_at)
                           VALUES (%s, NULL, NULL, UTC_TIMESTAMP(6),
                                   TIMESTAMPADD(MINUTE, 30, UTC_TIMESTAMP(6)), NULL)
                           ON DUPLICATE KEY UPDATE
                               user_id = NULL, token_hash = NULL,
                               requested_at = UTC_TIMESTAMP(6), used_at = NULL""",
                        (key,),
                    )

        if send_to:
            reset_url = f"{public_url}/?{urlencode({'reset_token': raw_token})}"
            message = EmailMessage()
            message["Subject"] = "컬처링크 비밀번호 재설정"
            message["From"] = sender
            message["To"] = send_to
            message.set_content(
                "컬처링크 비밀번호 재설정 요청을 받았습니다.\n"
                "아래 링크에서 새 비밀번호를 설정해주세요. 링크는 30분 동안 유효하며 한 번만 사용할 수 있습니다.\n\n"
                f"{reset_url}\n\n요청하지 않았다면 이 메일을 무시해주세요."
            )
            try:
                context = ssl.create_default_context()
                port = int(os.getenv("CULTURELINK_SMTP_PORT", "587"))
                if os.getenv("CULTURELINK_SMTP_SSL", "0") == "1":
                    with smtplib.SMTP_SSL(host, port, context=context, timeout=15) as smtp:
                        smtp.login(username, password)
                        smtp.send_message(message)
                else:
                    with smtplib.SMTP(host, port, timeout=15) as smtp:
                        smtp.starttls(context=context)
                        smtp.login(username, password)
                        smtp.send_message(message)
            except Exception as error:
                with transaction() as connection:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            """UPDATE auth_password_resets
                               SET token_hash = NULL, used_at = UTC_TIMESTAMP(6)
                               WHERE email_key = %s AND token_hash = %s""",
                            (key, token_hash),
                        )
                LOGGER.warning(
                    "Password reset email delivery failed: %s",
                    type(error).__name__,
                )

    def reset_password(self, token, new_password):
        """유효한 재설정 링크를 한 번 사용해 비밀번호를 교체한다."""
        from auth_service import validate_password

        validate_password(new_password)
        if not isinstance(token, str) or not 20 <= len(token) <= 128:
            raise AuthError("INVALID_RESET_TOKEN")
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        with transaction() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """SELECT email_key, user_id
                       FROM auth_password_resets
                       WHERE token_hash = %s AND used_at IS NULL
                         AND expires_at > UTC_TIMESTAMP(6)
                       FOR UPDATE""",
                    (token_hash,),
                )
                reset = cursor.fetchone()
                if not reset or not reset["user_id"]:
                    raise AuthError("INVALID_RESET_TOKEN")
                cursor.execute(
                    """UPDATE auth_accounts SET password_hash = %s
                       WHERE user_id = %s""",
                    (PASSWORD_HASHER.hash(new_password), reset["user_id"]),
                )
                cursor.execute(
                    """UPDATE auth_password_resets
                       SET used_at = UTC_TIMESTAMP(6), token_hash = NULL
                       WHERE email_key = %s""",
                    (reset["email_key"],),
                )
                cursor.execute(
                    """DELETE FROM auth_login_attempts WHERE email_key = %s""",
                    (reset["email_key"],),
                )
        return True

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
