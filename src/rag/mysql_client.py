import os

from pathlib import Path
from contextlib import contextmanager

import pymysql

from dotenv import load_dotenv
from pymysql.cursors import DictCursor


ROOT = Path(__file__).resolve().parents[2]

load_dotenv(ROOT / ".env")


def get_connection():

    password = os.getenv(
        "CDC_MYSQL_APP_PASSWORD"
    )

    if not password:
        raise RuntimeError(
            "MYSQL_PASSWORD_NOT_CONFIGURED"
        )

    return pymysql.connect(
        host=os.getenv(
            "CULTURELINK_MYSQL_HOST",
            "127.0.0.1"
        ),
        port=int(
            os.getenv(
                "CULTURELINK_MYSQL_PORT",
                "13306"
            )
        ),
        user="cultureflow_app",
        password=password,
        database="cultureflow_app",
        charset="utf8mb4",
        cursorclass=DictCursor,
        autocommit=False,
        connect_timeout=5,
        read_timeout=15,
        write_timeout=15
    )


@contextmanager
def transaction():

    connection = get_connection()

    try:

        yield connection

        connection.commit()

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()
