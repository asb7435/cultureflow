import os
import re
import subprocess

from dotenv import load_dotenv


load_dotenv()

password = os.environ.get(
    "CDC_MYSQL_DEBEZIUM_PASSWORD", ""
)

if not re.fullmatch(
    r"[0-9a-f]{48}", password
):
    raise RuntimeError(
        "CDC 비밀번호 설정 누락 또는 형식 오류"
    )

sql = f"""
CREATE USER IF NOT EXISTS
    'cultureflow_cdc'@'%'
    IDENTIFIED BY '{password}';

ALTER USER
    'cultureflow_cdc'@'%'
    IDENTIFIED BY '{password}';

GRANT RELOAD,
      SHOW DATABASES,
      REPLICATION SLAVE,
      REPLICATION CLIENT
ON *.*
TO 'cultureflow_cdc'@'%';

GRANT SELECT,
      LOCK TABLES
ON cultureflow_app.*
TO 'cultureflow_cdc'@'%';

SELECT
    USER,
    HOST,
    PLUGIN,
    ACCOUNT_LOCKED
FROM mysql.user
WHERE USER = 'cultureflow_cdc';

SHOW GRANTS FOR 'cultureflow_cdc'@'%';
"""

command = [
    "docker",
    "exec",
    "-i",
    "cultureflow-mysql",
    "sh",
    "-c",
    'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
]

result = subprocess.run(
    command,
    input=sql,
    text=True,
    capture_output=True
)

if result.returncode != 0:

    error = result.stderr.replace(
        password,
        "[REDACTED]"
    )

    print(error)

    raise RuntimeError(
        "CDC 계정 생성 실패"
    )

print(
    result.stdout.replace(
        password,
        "[REDACTED]"
    )
)

print("[PASS] CDC user and grants configured")


# CDC 계정으로 실제 접속 및 조회 검증
connection_command = [
    "docker",
    "exec",
    "-i",
    "cultureflow-mysql",
    "sh",
    "-c",
    (
        'IFS= read -r MYSQL_PWD; '
        'export MYSQL_PWD; '
        'exec mysql '
        '-h 127.0.0.1 '
        '-ucultureflow_cdc '
        'cultureflow_app '
        '-e "SELECT CURRENT_USER(); '
        'SHOW TABLES; '
        'SELECT COUNT(*) FROM users;"'
    )
]

result = subprocess.run(
    connection_command,
    input=password + "\n",
    text=True,
    capture_output=True
)

if result.returncode != 0:

    print(
        result.stderr.replace(
            password,
            "[REDACTED]"
        )
    )

    raise RuntimeError(
        "CDC 계정 연결 검증 실패"
    )

print(result.stdout)

print("[PASS] CDC account connection")
print("[SUCCESS] CDC user setup completed")
