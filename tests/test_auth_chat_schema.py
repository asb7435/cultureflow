import subprocess
import requests


DATABASE = "cultureflow_app"

CONNECT_URL = "http://127.0.0.1:18083"


EXPECTED_COLUMNS = {

    "auth_accounts": [
        "user_id",
        "email",
        "password_hash",
        "last_login_at",
        "created_at",
        "updated_at"
    ],

    "conversations": [
        "conversation_id",
        "user_id",
        "title",
        "created_at",
        "updated_at"
    ],

    "chat_messages": [
        "message_id",
        "conversation_id",
        "role",
        "content",
        "response_json",
        "created_at"
    ]
}


def mysql(sql):

    command = [
        "docker",
        "exec",
        "-i",
        "cultureflow-mysql",
        "sh",
        "-c",
        (
            'MYSQL_PWD="$MYSQL_PASSWORD" '
            'exec mysql '
            '--default-character-set=utf8mb4 '
            '-ucultureflow_app '
            '--batch --raw --skip-column-names '
            'cultureflow_app'
        )
    ]

    process = subprocess.run(
        command,
        input=sql,
        text=True,
        capture_output=True,
        check=True
    )

    return [
        line.split("\t")
        for line in process.stdout.splitlines()
        if line.strip()
    ]


def test_tables():

    rows = mysql("""
        SELECT TABLE_NAME, ENGINE
        FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = 'cultureflow_app'
        ORDER BY TABLE_NAME;
    """)

    tables = dict(rows)

    expected = {
        "users",
        "favorites",
        "user_events",
        "auth_accounts",
        "conversations",
        "chat_messages"
    }

    assert expected <= tables.keys()

    assert all(
        tables[table] == "InnoDB"
        for table in expected
    )

    print("[PASS] TC01 Required tables 6/6")


def test_columns():

    rows = mysql("""
        SELECT TABLE_NAME, COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = 'cultureflow_app'
          AND TABLE_NAME IN (
              'auth_accounts',
              'conversations',
              'chat_messages'
          )
        ORDER BY TABLE_NAME, ORDINAL_POSITION;
    """)

    actual = {}

    for table, column in rows:

        actual.setdefault(
            table, []
        ).append(column)

    assert actual == EXPECTED_COLUMNS, actual

    print("[PASS] TC02 Schema columns 17/17")


def test_foreign_keys():

    rows = mysql("""
        SELECT
            TABLE_NAME,
            COLUMN_NAME,
            REFERENCED_TABLE_NAME,
            REFERENCED_COLUMN_NAME
        FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA = 'cultureflow_app'
          AND TABLE_NAME IN (
              'auth_accounts',
              'conversations',
              'chat_messages'
          )
          AND REFERENCED_TABLE_NAME IS NOT NULL;
    """)

    expected = {
        (
            "auth_accounts",
            "user_id",
            "users",
            "user_id"
        ),
        (
            "conversations",
            "user_id",
            "users",
            "user_id"
        ),
        (
            "chat_messages",
            "conversation_id",
            "conversations",
            "conversation_id"
        )
    }

    assert {
        tuple(row) for row in rows
    } == expected

    print("[PASS] TC03 Foreign keys 3/3")


def test_unique_email():

    rows = mysql("""
        SELECT
            INDEX_NAME,
            COLUMN_NAME,
            NON_UNIQUE
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA = 'cultureflow_app'
          AND TABLE_NAME = 'auth_accounts'
          AND INDEX_NAME = 'uq_auth_email'
        ORDER BY SEQ_IN_INDEX;
    """)

    assert rows == [
        ["uq_auth_email", "email", "0"]
    ]

    print("[PASS] TC04 Unique email constraint")


def test_chat_indexes():

    rows = mysql("""
        SELECT
            TABLE_NAME,
            INDEX_NAME,
            COLUMN_NAME
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA = 'cultureflow_app'
          AND INDEX_NAME IN (
              'idx_conversations_user_updated',
              'idx_messages_conversation'
          )
        ORDER BY
            TABLE_NAME,
            INDEX_NAME,
            SEQ_IN_INDEX;
    """)

    indexes = {}

    for table, name, column in rows:

        indexes.setdefault(
            (table, name), []
        ).append(column)

    assert indexes == {
        (
            "conversations",
            "idx_conversations_user_updated"
        ): [
            "user_id",
            "updated_at",
            "conversation_id"
        ],
        (
            "chat_messages",
            "idx_messages_conversation"
        ): [
            "conversation_id",
            "message_id"
        ]
    }

    print("[PASS] TC05 Chat lookup indexes")


def test_json_type():

    rows = mysql("""
        SELECT DATA_TYPE
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = 'cultureflow_app'
          AND TABLE_NAME = 'chat_messages'
          AND COLUMN_NAME = 'response_json';
    """)

    assert rows == [["json"]]

    print("[PASS] TC06 Structured response storage")


def test_cascade_rules():

    rows = mysql("""
        SELECT
            TABLE_NAME,
            CONSTRAINT_NAME,
            DELETE_RULE
        FROM information_schema.REFERENTIAL_CONSTRAINTS
        WHERE CONSTRAINT_SCHEMA = 'cultureflow_app'
          AND CONSTRAINT_NAME IN (
              'fk_auth_user',
              'fk_conversation_user',
              'fk_message_conversation'
          );
    """)

    assert len(rows) == 3

    assert all(
        row[2] == "CASCADE"
        for row in rows
    )

    print("[PASS] TC07 Cascade delete rules")


def test_cdc_scope():

    response = requests.get(
        CONNECT_URL + "/connectors",
        timeout=10
    )

    response.raise_for_status()

    connectors = response.json()

    expected = {
        "cultureflow_app.users",
        "cultureflow_app.favorites",
        "cultureflow_app.user_events"
    }

    excluded = {
        "cultureflow_app.auth_accounts",
        "cultureflow_app.conversations",
        "cultureflow_app.chat_messages"
    }

    matching_connectors = []

    for name in connectors:

        response = requests.get(
            CONNECT_URL
            + f"/connectors/{name}/config",
            timeout=10
        )

        response.raise_for_status()

        config = response.json()

        if config.get("topic.prefix") != "cultureflow":
            continue

        included = {
            table.strip()
            for table in config.get(
                "table.include.list", ""
            ).split(",")
            if table.strip()
        }

        assert included == expected, included

        assert not included & excluded

        matching_connectors.append(name)

        print("CONNECTOR:", name)
        print("CDC_TABLES:", sorted(included))

        response = requests.get(
            CONNECT_URL
            + f"/connectors/{name}/status",
            timeout=10
        )

        response.raise_for_status()

        status = response.json()

        assert (
            status["connector"]["state"]
            == "RUNNING"
        )

        assert status["tasks"]

        assert all(
            task["state"] == "RUNNING"
            for task in status["tasks"]
        )

    assert len(matching_connectors) == 1

    print("[PASS] TC08 CDC scope isolation")


def main():

    tests = [
        test_tables,
        test_columns,
        test_foreign_keys,
        test_unique_email,
        test_chat_indexes,
        test_json_type,
        test_cascade_rules,
        test_cdc_scope
    ]

    for test in tests:
        test()

    print("\n===== AUTH CHAT SCHEMA SUMMARY =====")
    print("TEST_CASES:", len(tests))
    print("PASSED:", len(tests))
    print("FAILED: 0")
    print("AUTH_SCHEMA: PASS")
    print("CHAT_SCHEMA: PASS")
    print("FOREIGN_KEYS: PASS")
    print("CDC_SCOPE: PASS")
    print("CONNECTOR_STATUS: RUNNING")

    print("[SUCCESS] Auth and chat schema")


if __name__ == "__main__":
    main()
