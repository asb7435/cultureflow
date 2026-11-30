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
    REPORT_DIR
    / "container_chat_favorite_e2e_report.json"
)

CONTAINER = "cultureflow-culturelink"

PROBE = r'''
import os
import json
import uuid
import secrets
import hashlib

from auth_service import AuthService
from rag_chain import RagChain

from chat_repository import (
    ChatRepository,
    ChatError
)

from favorite_repository import (
    FavoriteRepository
)

from mysql_client import get_connection

token = uuid.uuid4().hex

emails = [
    f"culturelink-chat-a-{token}@example.invalid",
    f"culturelink-chat-b-{token}@example.invalid"
]

password = "Aa9!" + secrets.token_urlsafe(12)

auth = AuthService()
chat = ChatRepository()
favorite = FavoriteRepository()

results = []

state = {
    "user_a": None,
    "user_b": None,
    "response": None,
    "conversation_id": None,
    "event_key": None
}

QUESTION = "무료 문화행사 추천해 줘"
SECOND_QUESTION = "추천한 행사 다시 보여줘"
NEW_TITLE = "E2E 채팅 제목 수정"


def query(sql, parameters=()):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(sql, parameters)

            return cursor.fetchall()

    finally:

        connection.close()


def test(name, function):

    started = __import__("time").monotonic()

    try:

        details = function()

        result = {
            "name": name,
            "status": "PASS",
            "details": details or {}
        }

    except Exception as error:

        result = {
            "name": name,
            "status": "FAIL",
            "error_type": type(error).__name__
        }

        if isinstance(error, AssertionError):

            code = str(error)

            if code.isidentifier() and len(code) < 100:
                result["error_code"] = code

    result["duration_seconds"] = round(
        __import__("time").monotonic() - started,
        3
    )

    results.append(result)


def require(*keys):

    for key in keys:

        assert state[key] is not None, (
            "PREREQUISITE_MISSING"
        )


def user_ids():

    rows = query(
        """
        SELECT user_id, email
        FROM auth_accounts
        WHERE email IN (%s, %s)
        """,
        tuple(emails)
    )

    return {
        row["email"]: int(row["user_id"])
        for row in rows
    }


def check_users():

    for index, email in enumerate(emails):

        auth.register(
            name=f"E2E 사용자 {index + 1}",
            email=email,
            password=password
        )

    users = user_ids()

    assert set(users) == set(emails)

    state["user_a"] = users[emails[0]]
    state["user_b"] = users[emails[1]]

    assert state["user_a"] != state["user_b"]

    return {
        "synthetic_users_created": 2
    }


def check_rag():

    require("user_a")

    response = RagChain().answer(
        question=QUESTION,
        user_id=state["user_a"],
        top_k=3
    )

    assert response["status"] == "SUCCESS"

    sources = response["sources"]

    assert 1 <= len(sources) <= 3

    assert all(
        source["event_key"]
        for source in sources
    )

    state["response"] = response

    state["event_key"] = sources[0]["event_key"]

    return {
        "authenticated_user_recommendation": True,
        "recommended_count": len(sources),
        "retrieval_mode": response.get(
            "retrieval_mode"
        ),
        "generation_mode": response.get(
            "generation_mode"
        ),
        "personalization_mode": response.get(
            "personalization_mode"
        )
    }


def conversation_rows(user_id):

    return query(
        """
        SELECT *
        FROM conversations
        WHERE user_id = %s
        """,
        (user_id,)
    )


def message_rows(conversation_id):

    return query(
        """
        SELECT *
        FROM chat_messages
        WHERE conversation_id = %s
        ORDER BY message_id
        """,
        (conversation_id,)
    )


def check_new_chat():

    require("user_a", "response")

    chat.save_turn(
        user_id=state["user_a"],
        question=QUESTION,
        response=state["response"],
        conversation_id=None
    )

    rows = conversation_rows(
        state["user_a"]
    )

    assert len(rows) == 1

    conversation_id = int(
        rows[0]["conversation_id"]
    )

    state["conversation_id"] = conversation_id

    messages = message_rows(conversation_id)

    assert len(messages) == 2

    return {
        "conversation_created": True,
        "messages_saved": 2
    }


def check_append_chat():

    require(
        "user_a",
        "response",
        "conversation_id"
    )

    # Persistence test only.
    # Reuse the actual RAG response rather than
    # claim that multi-turn reasoning is supported.

    chat.save_turn(
        user_id=state["user_a"],
        question=SECOND_QUESTION,
        response=state["response"],
        conversation_id=state["conversation_id"]
    )

    assert len(
        conversation_rows(state["user_a"])
    ) == 1

    messages = message_rows(
        state["conversation_id"]
    )

    assert len(messages) == 4

    return {
        "same_conversation_preserved": True,
        "message_count": 4
    }


def check_chat_list():

    require(
        "user_a",
        "user_b",
        "conversation_id"
    )

    rows_a = chat.list_conversations(
        user_id=state["user_a"],
        limit=20,
        offset=0
    )

    rows_b = chat.list_conversations(
        user_id=state["user_b"],
        limit=20,
        offset=0
    )

    assert isinstance(rows_a, (list, tuple))
    assert isinstance(rows_b, (list, tuple))

    assert len(rows_a) == 1
    assert len(rows_b) == 0

    assert int(
        rows_a[0]["conversation_id"]
    ) == state["conversation_id"]

    return {
        "owner_conversation_count": len(rows_a),
        "other_user_conversation_count": len(rows_b)
    }


def check_messages():

    require(
        "user_a",
        "conversation_id",
        "response"
    )

    messages = chat.get_messages(
        user_id=state["user_a"],
        conversation_id=state["conversation_id"],
        limit=20,
        before_message_id=None
    )

    assert isinstance(messages, (list, tuple))

    assert len(messages) == 4

    roles = [
        row["role"]
        for row in messages
    ]

    assert roles.count("user") == 2
    assert roles.count("assistant") == 2

    raw = message_rows(
        state["conversation_id"]
    )

    assert [
        row["role"] for row in raw
    ] == [
        "user", "assistant",
        "user", "assistant"
    ]

    assert raw[0]["content"] == QUESTION

    assert raw[2]["content"] == SECOND_QUESTION

    assert raw[1]["content"] == (
        state["response"]["answer"]
    )

    assert raw[3]["content"] == (
        state["response"]["answer"]
    )

    return {
        "stored_message_count": 4,
        "user_messages": 2,
        "assistant_messages": 2,
        "message_content_verified": True,
        "message_order_verified": True
    }


def check_rename():

    require(
        "user_a",
        "conversation_id"
    )

    chat.rename_conversation(
        user_id=state["user_a"],
        conversation_id=state["conversation_id"],
        title=NEW_TITLE
    )

    rows = conversation_rows(
        state["user_a"]
    )

    assert len(rows) == 1

    assert rows[0]["title"] == NEW_TITLE

    return {
        "title_updated": True
    }


def check_cross_user_read():

    require(
        "user_b",
        "conversation_id"
    )

    denied = False

    try:

        response = chat.get_messages(
            user_id=state["user_b"],
            conversation_id=state["conversation_id"],
            limit=20,
            before_message_id=None
        )

        denied = response == []

    except ChatError:

        denied = True

    assert denied, "CROSS_USER_READ_ALLOWED"

    return {
        "unauthorized_read_blocked": True
    }


def check_cross_user_mutation():

    require(
        "user_a",
        "user_b",
        "conversation_id"
    )

    try:

        chat.rename_conversation(
            user_id=state["user_b"],
            conversation_id=state["conversation_id"],
            title="UNAUTHORIZED_CHANGE"
        )

    except ChatError:
        pass

    try:

        chat.delete_conversation(
            user_id=state["user_b"],
            conversation_id=state["conversation_id"]
        )

    except ChatError:
        pass

    rows = conversation_rows(
        state["user_a"]
    )

    assert len(rows) == 1

    assert rows[0]["title"] == NEW_TITLE

    assert len(
        message_rows(
            state["conversation_id"]
        )
    ) == 4

    return {
        "unauthorized_rename_blocked": True,
        "unauthorized_delete_blocked": True,
        "owner_data_preserved": True
    }


def favorite_count(user_id, event_key):

    rows = query(
        """
        SELECT COUNT(*) AS count_rows
        FROM favorites
        WHERE user_id = %s
          AND event_key = %s
        """,
        (user_id, event_key)
    )

    return int(rows[0]["count_rows"])


def activity_count(user_id, event_key, action_type):

    rows = query(
        """
        SELECT COUNT(*) AS count_rows
        FROM user_events
        WHERE user_id = %s
          AND event_key = %s
          AND action_type = %s
        """,
        (
            user_id,
            event_key,
            action_type
        )
    )

    return int(rows[0]["count_rows"])


def check_add_favorite():

    require("user_a", "event_key")

    favorite.add_favorite(
        user_id=state["user_a"],
        event_key=state["event_key"]
    )

    assert favorite.is_favorite(
        user_id=state["user_a"],
        event_key=state["event_key"]
    )

    assert favorite_count(
        state["user_a"],
        state["event_key"]
    ) == 1

    assert activity_count(
        state["user_a"],
        state["event_key"],
        "FAVORITE"
    ) == 1

    return {
        "favorite_created": True,
        "favorite_activity_created": True
    }


def check_duplicate_favorite():

    require("user_a", "event_key")

    favorite.add_favorite(
        user_id=state["user_a"],
        event_key=state["event_key"]
    )

    assert favorite_count(
        state["user_a"],
        state["event_key"]
    ) == 1

    assert activity_count(
        state["user_a"],
        state["event_key"],
        "FAVORITE"
    ) == 1

    return {
        "duplicate_favorite_prevented": True,
        "duplicate_activity_prevented": True
    }


def check_favorite_isolation():

    require(
        "user_a",
        "user_b",
        "event_key"
    )

    rows_a = favorite.list_favorites(
        user_id=state["user_a"],
        limit=20,
        offset=0
    )

    rows_b = favorite.list_favorites(
        user_id=state["user_b"],
        limit=20,
        offset=0
    )

    assert isinstance(rows_a, (list, tuple))

    assert isinstance(rows_b, (list, tuple))

    assert len(rows_a) == 1

    assert len(rows_b) == 0

    assert not favorite.is_favorite(
        user_id=state["user_b"],
        event_key=state["event_key"]
    )

    return {
        "owner_favorites": 1,
        "other_user_favorites": 0,
        "user_isolation_verified": True
    }


def check_remove_favorite():

    require("user_a", "event_key")

    for _ in range(2):

        favorite.remove_favorite(
            user_id=state["user_a"],
            event_key=state["event_key"]
        )

    assert not favorite.is_favorite(
        user_id=state["user_a"],
        event_key=state["event_key"]
    )

    assert favorite_count(
        state["user_a"],
        state["event_key"]
    ) == 0

    assert activity_count(
        state["user_a"],
        state["event_key"],
        "UNFAVORITE"
    ) == 1

    return {
        "favorite_removed": True,
        "repeated_delete_idempotent": True,
        "unfavorite_activity_count": 1
    }


def check_delete_chat():

    require(
        "user_a",
        "conversation_id"
    )

    chat.delete_conversation(
        user_id=state["user_a"],
        conversation_id=state["conversation_id"]
    )

    assert not conversation_rows(
        state["user_a"]
    )

    assert not message_rows(
        state["conversation_id"]
    )

    return {
        "conversation_deleted": True,
        "child_messages_deleted": True
    }


def cleanup():

    connection = get_connection()

    deleted_users = 0

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT user_id, email
                FROM auth_accounts
                WHERE email IN (%s, %s)
                """,
                tuple(emails)
            )

            accounts = cursor.fetchall()

            ids = [
                int(row["user_id"])
                for row in accounts
            ]

            assert len(ids) <= 2

            for user_id in ids:

                cursor.execute(
                    """
                    DELETE FROM user_events
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM favorites
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM chat_messages
                    WHERE conversation_id IN (
                        SELECT conversation_id
                        FROM conversations
                        WHERE user_id = %s
                    )
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM conversations
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                cursor.execute(
                    """
                    DELETE FROM auth_accounts
                    WHERE user_id = %s
                      AND email IN (%s, %s)
                    """,
                    (user_id, *emails)
                )

                cursor.execute(
                    """
                    DELETE FROM users
                    WHERE user_id = %s
                    """,
                    (user_id,)
                )

                deleted_users += cursor.rowcount

                for table in (
                    "users",
                    "auth_accounts",
                    "conversations",
                    "favorites",
                    "user_events"
                ):

                    cursor.execute(
                        f"SELECT COUNT(*) AS remaining "
                        f"FROM `{table}` "
                        "WHERE user_id = %s",
                        (user_id,)
                    )

                    assert (
                        cursor.fetchone()["remaining"]
                        == 0
                    )

            cursor.execute(
                """
                SELECT COUNT(*) AS remaining
                FROM auth_accounts
                WHERE email IN (%s, %s)
                """,
                tuple(emails)
            )

            assert cursor.fetchone()["remaining"] == 0

        connection.commit()

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()

    return {
        "deleted_test_users": deleted_users,
        "test_data_remaining": 0,
        "cleanup_verified": True
    }


assert os.getuid() == 10001

checks = [
    ("TC01 Synthetic users", check_users),
    ("TC02 Authenticated RAG", check_rag),
    ("TC03 New conversation", check_new_chat),
    ("TC04 Append chat turn", check_append_chat),
    ("TC05 Conversation listing", check_chat_list),
    ("TC06 Message integrity", check_messages),
    ("TC07 Conversation rename", check_rename),
    ("TC08 Unauthorized read", check_cross_user_read),
    ("TC09 Unauthorized mutation", check_cross_user_mutation),
    ("TC10 Add favorite", check_add_favorite),
    ("TC11 Favorite idempotency", check_duplicate_favorite),
    ("TC12 Favorite isolation", check_favorite_isolation),
    ("TC13 Remove favorite", check_remove_favorite),
    ("TC14 Delete conversation", check_delete_chat)
]

try:

    for label, function in checks:

        test(label, function)

finally:

    test(
        "TC15 Synthetic data cleanup",
        cleanup
    )

print(
    "FINAL_RESULT:",
    json.dumps({
        "results": results,
        "runtime_uid": os.getuid()
    }, ensure_ascii=False),
    flush=True
)
'''


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def read_report(filename):

    data = json.loads(
        (REPORT_DIR / filename).read_text(
            encoding="utf-8"
        )
    )

    assert data["status"] == "PASS"

    return data


def main():

    started = time.monotonic()

    print("===== CONTAINER CHAT AND FAVORITE E2E =====")

    evidence = read_report(
        "temporal_v2_deployment_report.json"
    )

    authentication = read_report(
        "container_auth_e2e_report.json"
    )

    assert authentication["passed"] == 12

    assert authentication[
        "test_data_cleanup_verified"
    ]

    before = deployment.inspect_runtime()

    info = deployment.inspect_container(
        CONTAINER
    )

    assert info["Id"] == evidence["new_container_id"]

    assert info["Image"] == evidence["new_image_id"]

    assert info["State"]["Health"]["Status"] == (
        "healthy"
    )

    print("[PASS] Deployment and authentication evidence")

    process = subprocess.run(
        [
            "docker", "exec",
            CONTAINER,
            "python", "-u", "-c", PROBE
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=300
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
            "CHAT_FAVORITE_PROBE_INCOMPLETE"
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
        "name": "TC16 Container stability",
        "status": (
            "PASS" if stable else "FAIL"
        )
    })

    print("\n===== CHAT AND FAVORITE TEST RESULTS =====")

    for result in results:

        print(
            f'[{result["status"]}]',
            result["name"],
            "|",
            json.dumps(
                result.get(
                    "details",
                    {
                        "error_type":
                            result.get("error_type"),
                        "error_code":
                            result.get("error_code")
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
        if passed == 16 and failed == 0
        else "REVIEW_REQUIRED"
    )

    cleanup_verified = any(
        row["name"] == "TC15 Synthetic data cleanup"
        and row["status"] == "PASS"
        for row in results
    )

    report = {
        "task": "TASK-052-06-D",
        "status": status,
        "scope": "LIVE_CONTAINER_CHAT_FAVORITE",
        "test_cases": len(results),
        "passed": passed,
        "failed": failed,
        "container_id": current["Id"],
        "image_id": current["Image"],
        "results": results,
        "test_data_cleanup_verified":
            cleanup_verified,
        "synthetic_test_data_only": True,
        "database_modified": True,
        "passwords_logged": False,
        "image_rebuilt": False,
        "infrastructure_unchanged": before == after,
        "container_oom_killed":
            current["State"]["OOMKilled"],
        "browser_ui_verified": False,
        "multi_turn_reasoning_verified": False,
        "cdc_downstream_verified": False,
        "duration_seconds": round(
            time.monotonic() - started, 3
        ),
        "checked_at": timestamp()
    }

    temporary = REPORT.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)

    print("\n===== CHAT AND FAVORITE E2E SUMMARY =====")
    print("STATUS:", status)
    print("TEST_CASES:", len(results))
    print("PASSED:", passed)
    print("FAILED:", failed)
    print("SYNTHETIC_TEST_DATA_ONLY: True")
    print("TEST_DATA_CLEANUP:", cleanup_verified)
    print("PASSWORDS_LOGGED: False")
    print("IMAGE_REBUILT: False")
    print("INFRASTRUCTURE_UNCHANGED:", before == after)
    print("OOM_KILLED:", current["State"]["OOMKilled"])
    print("CDC_DOWNSTREAM_VERIFIED: False")
    print("DURATION_SECONDS:", report["duration_seconds"])
    print("REPORT:", REPORT)

    if status != "PASS":

        raise SystemExit(
            "CHAT_FAVORITE_E2E_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-052-06-D")


if __name__ == "__main__":
    main()
