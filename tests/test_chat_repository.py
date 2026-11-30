import sys
import secrets

from uuid import uuid4
from datetime import date
from decimal import Decimal
from unittest.mock import patch

sys.path.insert(0, "src/rag")

from mysql_client import transaction
from secure_auth_service import SecureAuthService

from chat_repository import (
    ChatRepository,
    ChatError,
    generate_title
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


def expect_error(function, expected):

    try:

        function()

    except ChatError as error:

        assert str(error) == expected, str(error)

        return

    raise AssertionError(
        "EXPECTED_CHAT_ERROR"
    )


def make_response(answer):

    return {
        "status": "SUCCESS",
        "answer": answer,
        "sources": [
            {
                "event_key": "TEST_EVENT",
                "title": "합성 테스트 전시",
                "start_date": date(2026, 12, 1),
                "recommendation_score":
                    Decimal("0.82"),
                "price": "무료",
                "source_url":
                    "https://example.invalid/event"
            }
        ],
        "validated_reasons": [],
        "retrieval_mode": "HYBRID",
        "personalization_mode": "COLD_START"
    }


def main():

    service = SecureAuthService()

    repository = ChatRepository()

    token = uuid4().hex[:12]

    users = []

    try:

        for suffix in ("A", "B"):

            user = service.register(
                f"CHAT_TEST_{suffix}_{token}",
                f"{token}-{suffix.lower()}"
                "@example.invalid",
                secrets.token_urlsafe(24)
            )

            users.append(user["user_id"])

        user_a, user_b = users

        # TC01: 첫 질문과 AI 답변 저장

        result = repository.save_turn(
            user_a,
            "서울 무료 전시 추천해줘",
            make_response("무료 전시 추천 결과")
        )

        conversation_id = result[
            "conversation_id"
        ]

        assert result["title"] == (
            "서울 무료 전시 추천해줘"
        )

        print("[PASS] TC01 Create conversation")

        # TC02: 동일 채팅방에 추가 대화

        repository.save_turn(
            user_a,
            "주말에 볼 수 있는 전시는?",
            make_response("주말 전시 추천 결과"),
            conversation_id
        )

        messages = repository.get_messages(
            user_a,
            conversation_id
        )

        assert len(messages) == 4

        assert [
            row["role"] for row in messages
        ] == [
            "user",
            "assistant",
            "user",
            "assistant"
        ]

        print("[PASS] TC02 Append messages")

        # TC03: 추천 결과 JSON 복원

        restored = messages[1][
            "response_json"
        ]

        source = restored["sources"][0]

        assert source["event_key"] == (
            "TEST_EVENT"
        )

        assert source["start_date"] == (
            "2026-12-01"
        )

        assert source[
            "recommendation_score"
        ] == "0.82"

        assert messages[0][
            "response_json"
        ] is None

        print("[PASS] TC03 Structured response")

        # TC04: 새로운 Repository 인스턴스에서
        # 기존 데이터 복원

        another_repository = ChatRepository()

        restored_messages = (
            another_repository.get_messages(
                user_a,
                conversation_id
            )
        )

        assert restored_messages == messages

        print("[PASS] TC04 Persistent storage")

        # TC05: 계정별 채팅 목록 분리

        second = repository.save_turn(
            user_b,
            "다른 사용자 검색",
            make_response("다른 사용자 결과")
        )

        second_id = second["conversation_id"]

        list_a = repository.list_conversations(
            user_a
        )

        list_b = repository.list_conversations(
            user_b
        )

        assert [
            row["conversation_id"]
            for row in list_a
        ] == [conversation_id]

        assert [
            row["conversation_id"]
            for row in list_b
        ] == [second_id]

        print("[PASS] TC05 Account list isolation")

        # TC06: 타인 메시지 조회 차단

        expect_error(
            lambda: repository.get_messages(
                user_b,
                conversation_id
            ),
            "CONVERSATION_NOT_FOUND"
        )

        print("[PASS] TC06 Unauthorized read blocked")

        # TC07: 타인 채팅 메시지 추가 차단

        expect_error(
            lambda: repository.save_turn(
                user_b,
                "권한 검증 테스트",
                make_response("테스트 결과"),
                conversation_id
            ),
            "CONVERSATION_NOT_FOUND"
        )

        print("[PASS] TC07 Unauthorized append blocked")

        # TC08: 정상 제목 변경

        repository.rename_conversation(
            user_a,
            conversation_id,
            "서울 무료 전시 모음"
        )

        assert repository.list_conversations(
            user_a
        )[0]["title"] == (
            "서울 무료 전시 모음"
        )

        print("[PASS] TC08 Rename conversation")

        # TC09: 타인 채팅 제목 변경 및 삭제 차단

        expect_error(
            lambda: repository.rename_conversation(
                user_b,
                conversation_id,
                "변경 테스트"
            ),
            "CONVERSATION_NOT_FOUND"
        )

        expect_error(
            lambda: repository.delete_conversation(
                user_b,
                conversation_id
            ),
            "CONVERSATION_NOT_FOUND"
        )

        print("[PASS] TC09 Unauthorized mutation blocked")

        # TC10: 질문 저장 이후 AI 답변 저장 단계에
        # 인위적인 오류를 발생시켜 Rollback 검증

        original_insert = repository._insert_message

        def fail_assistant(
            cursor,
            conversation_id,
            role,
            content,
            response_json=None
        ):

            if role == "assistant":

                raise RuntimeError(
                    "INJECTED_WRITE_FAILURE"
                )

            return original_insert(
                cursor,
                conversation_id,
                role,
                content,
                response_json
            )

        with patch.object(
            repository,
            "_insert_message",
            side_effect=fail_assistant
        ):

            for target in (
                conversation_id,
                None
            ):

                try:

                    repository.save_turn(
                        user_a,
                        "트랜잭션 실패 테스트",
                        make_response("테스트 답변"),
                        target
                    )

                except RuntimeError as error:

                    assert str(error) == (
                        "INJECTED_WRITE_FAILURE"
                    )

                else:

                    raise AssertionError(
                        "FAILURE_NOT_RAISED"
                    )

        assert len(
            repository.get_messages(
                user_a,
                conversation_id
            )
        ) == 4

        assert len(
            repository.list_conversations(
                user_a
            )
        ) == 1

        print("[PASS] TC10 Atomic turn rollback")

        # TC11: 비활성 계정 차단

        execute(
            """
            UPDATE users
            SET is_active = FALSE
            WHERE user_id = %s
            """,
            (user_a,)
        )

        expect_error(
            lambda: repository.list_conversations(
                user_a
            ),
            "ACCESS_DENIED"
        )

        expect_error(
            lambda: repository.get_messages(
                user_a,
                conversation_id
            ),
            "ACCESS_DENIED"
        )

        execute(
            """
            UPDATE users
            SET is_active = TRUE
            WHERE user_id = %s
            """,
            (user_a,)
        )

        print("[PASS] TC11 Inactive account blocked")

        # TC12: 메시지 페이지네이션

        recent = repository.get_messages(
            user_a,
            conversation_id,
            limit=2
        )

        older = repository.get_messages(
            user_a,
            conversation_id,
            limit=2,
            before_message_id=recent[0][
                "message_id"
            ]
        )

        assert older + recent == messages

        print("[PASS] TC12 Message pagination")

        # TC13: 입력값 검증

        expect_error(
            lambda: repository.save_turn(
                user_a,
                " ",
                make_response("테스트 답변")
            ),
            "INVALID_TEXT"
        )

        expect_error(
            lambda: repository.save_turn(
                user_a,
                "정상 질문",
                None
            ),
            "INVALID_RESPONSE"
        )

        expect_error(
            lambda: repository.list_conversations(
                user_a,
                limit=0
            ),
            "INVALID_PAGINATION"
        )

        assert len(
            generate_title("가" * 100)
        ) == 36

        print("[PASS] TC13 Input validation")

        # TC14: 채팅 삭제 및 메시지 Cascade 검증

        assert repository.delete_conversation(
            user_a,
            conversation_id
        )

        remaining = query(
            """
            SELECT COUNT(*) AS cnt
            FROM chat_messages
            WHERE conversation_id = %s
            """,
            (conversation_id,)
        )

        assert remaining[0]["cnt"] == 0

        assert not repository.list_conversations(
            user_a
        )

        assert len(
            repository.list_conversations(
                user_b
            )
        ) == 1

        print("[PASS] TC14 Cascade deletion")

    finally:

        for user_id in users:

            execute(
                """
                DELETE FROM users
                WHERE user_id = %s
                """,
                (user_id,)
            )

        print("[PASS] Synthetic data cleanup")

    print("\n===== CHAT REPOSITORY SUMMARY =====")

    print("TEST_CASES: 14")
    print("PASSED: 14")
    print("FAILED: 0")
    print("CONVERSATION_CRUD: PASS")
    print("MESSAGE_PERSISTENCE: PASS")
    print("STRUCTURED_JSON: PASS")
    print("ACCOUNT_ISOLATION: PASS")
    print("ATOMIC_ROLLBACK: PASS")
    print("CASCADE_DELETE: PASS")
    print("PAGINATION: PASS")

    print("[SUCCESS] Chat repository validation")


if __name__ == "__main__":

    main()
