import re
import secrets
from datetime import date, datetime
from zoneinfo import ZoneInfo

from argon2 import PasswordHasher
from argon2.low_level import Type
from argon2.exceptions import (
    VerifyMismatchError,
    VerificationError,
    InvalidHashError
)

from pymysql.err import IntegrityError

from mysql_client import transaction


class AuthError(Exception):
    pass


PASSWORD_HASHER = PasswordHasher(
    time_cost=3,
    memory_cost=65536,
    parallelism=2,
    hash_len=32,
    salt_len=16,
    type=Type.ID
)

# 존재하지 않는 계정도 해시 검증을 수행하여
# 인증 응답 시간 차이를 줄인다.

DUMMY_HASH = PASSWORD_HASHER.hash(
    secrets.token_urlsafe(32)
)


EMAIL_PATTERN = re.compile(
    r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+"
    r"@[A-Za-z0-9-]+"
    r"(?:\.[A-Za-z0-9-]+)+$"
)

MIN_BIRTH_DATE = date(1000, 1, 1)


def latest_birth_date():
    return datetime.now(ZoneInfo("Asia/Seoul")).date()


def normalize_email(email):

    if not isinstance(email, str):
        raise AuthError("INVALID_EMAIL")

    email = email.strip().lower()

    if (
        len(email) > 254
        or not EMAIL_PATTERN.fullmatch(email)
    ):
        raise AuthError("INVALID_EMAIL")

    local, domain = email.rsplit("@", 1)

    if (
        len(local) > 64
        or local.startswith(".")
        or local.endswith(".")
        or ".." in local
        or any(
            part.startswith("-")
            or part.endswith("-")
            or len(part) > 63
            for part in domain.split(".")
        )
    ):
        raise AuthError("INVALID_EMAIL")

    return email


def validate_name(name):

    if not isinstance(name, str):
        raise AuthError("INVALID_NAME")

    name = name.strip()

    if not 2 <= len(name) <= 30:
        raise AuthError("INVALID_NAME")

    if any(
        ord(char) < 32
        or ord(char) == 127
        for char in name
    ):
        raise AuthError("INVALID_NAME")

    return name


def validate_password(password):

    if not isinstance(password, str):
        raise AuthError("INVALID_PASSWORD")

    if not 8 <= len(password) <= 20:
        raise AuthError("INVALID_PASSWORD")

    return password


def validate_birth_date(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        try:
            value = date.fromisoformat(value)
        except ValueError:
            raise AuthError("INVALID_BIRTH_DATE") from None

    if (
        type(value) is not date
        or not MIN_BIRTH_DATE <= value <= latest_birth_date()
    ):
        raise AuthError("INVALID_BIRTH_DATE")
    return value


def verify_password(stored_hash, password):

    try:

        return PASSWORD_HASHER.verify(
            stored_hash,
            password
        )

    except (
        VerifyMismatchError,
        VerificationError,
        InvalidHashError
    ):

        return False


class AuthService:

    def register(
        self,
        name,
        email,
        password,
        *,
        birth_date=None,
    ):

        name = validate_name(name)

        email = normalize_email(email)

        password = validate_password(password)

        if birth_date is not None:
            birth_date = validate_birth_date(birth_date)

        display_name = name if birth_date is None else "컬처링크 회원"

        password_hash = (
            PASSWORD_HASHER.hash(password)
        )

        try:

            with transaction() as connection:

                with connection.cursor() as cursor:

                    cursor.execute(
                        """
                        INSERT INTO users (
                            user_name,
                            preferred_district,
                            is_active
                        )
                        VALUES (%s, NULL, TRUE)
                        """,
                        (display_name,)
                    )

                    user_id = cursor.lastrowid

                    cursor.execute(
                        """
                        INSERT INTO auth_accounts (
                            user_id,
                            email,
                            password_hash
                        )
                        VALUES (%s, %s, %s)
                        """,
                        (
                            user_id,
                            email,
                            password_hash
                        )
                    )

                    if birth_date is not None:
                        cursor.execute(
                            """
                            INSERT INTO auth_account_profiles (user_id, full_name, birth_date)
                            VALUES (%s, %s, %s)
                            """,
                            (user_id, name, birth_date),
                        )

        except IntegrityError as error:

            if error.args[0] == 1062:
                raise AuthError(
                    "EMAIL_ALREADY_REGISTERED"
                ) from None

            raise

        return {
            "user_id": user_id,
            "user_name": name,
            "email": email
        }

    def login(self, email, password):

        try:

            email = normalize_email(email)

            if (
                not isinstance(password, str)
                or not 1 <= len(password) <= 128
            ):
                raise AuthError(
                    "INVALID_CREDENTIALS"
                )

        except AuthError:

            raise AuthError(
                "INVALID_CREDENTIALS"
            ) from None

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT
                        u.user_id,
                        COALESCE(p.full_name, u.user_name) AS user_name,
                        u.is_active,
                        a.email,
                        a.password_hash
                    FROM auth_accounts a
                    INNER JOIN users u
                        ON a.user_id = u.user_id
                    LEFT JOIN auth_account_profiles p
                        ON p.user_id = a.user_id
                    WHERE a.email = %s
                    """,
                    (email,)
                )

                account = cursor.fetchone()

                stored_hash = (
                    account["password_hash"]
                    if account else DUMMY_HASH
                )

                valid = verify_password(
                    stored_hash,
                    password
                )

                if (
                    not account
                    or not valid
                    or not account["is_active"]
                ):
                    raise AuthError(
                        "INVALID_CREDENTIALS"
                    )

                if (
                    PASSWORD_HASHER
                    .check_needs_rehash(stored_hash)
                ):

                    stored_hash = (
                        PASSWORD_HASHER.hash(password)
                    )

                    cursor.execute(
                        """
                        UPDATE auth_accounts
                        SET password_hash = %s
                        WHERE user_id = %s
                        """,
                        (
                            stored_hash,
                            account["user_id"]
                        )
                    )

                cursor.execute(
                    """
                    UPDATE auth_accounts
                    SET last_login_at =
                        CURRENT_TIMESTAMP(6)
                    WHERE user_id = %s
                    """,
                    (account["user_id"],)
                )

                return {
                    "user_id": account["user_id"],
                    "user_name": account["user_name"],
                    "email": account["email"]
                }

    def get_user(self, user_id):

        if (
            type(user_id) is not int
            or not 1 <= user_id <= 2**64 - 1
        ):
            return None

        with transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT
                        u.user_id,
                        COALESCE(p.full_name, u.user_name) AS user_name,
                        u.preferred_district,
                        a.email
                    FROM users u
                    INNER JOIN auth_accounts a
                        ON u.user_id = a.user_id
                    LEFT JOIN auth_account_profiles p
                        ON p.user_id = a.user_id
                    WHERE u.user_id = %s
                      AND u.is_active = TRUE
                    """,
                    (user_id,)
                )

                return cursor.fetchone()
