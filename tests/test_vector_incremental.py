import copy
import sys
import uuid

from collections import Counter
from pathlib import Path


sys.path.insert(
    0,
    str(
        Path(__file__).resolve().parents[1]
        / "src/rag"
    )
)

import index_gold_events as base
import sync_gold_events as sync


def make_event(key, text, district):

    return {
        "event_key": key,
        "title": text,
        "district": district,
        "category": "전시/미술",
        "venue": "테스트 문화센터",
        "start_date": "2026-11-29",
        "end_date": "2027-12-31",
        "price_type": "FREE",
        "min_price": 0,
        "max_price": 0,
        "fee_text": "무료",
        "is_price_searchable": True,
        "event_status": "ONGOING",
        "official_url": None,
        "source_url": None,
        "search_text": text,
        "source_hash": base.hash_value(
            [key, text, district]
        ),
        "as_of_date": "2026-11-29",
        "gold_run_id": "TEST_RUN_001"
    }


def build(events):

    return base.build_documents(
        events,
        base.EXPECTED_MODEL_DIGEST
    )


def no_change():

    # 격리된 고정 테스트 데이터를 사용한다.
    return None


def assert_counts(actual, expected):

    assert actual == expected, {
        "actual": actual,
        "expected": expected
    }


def run_tests():

    original_collection = base.COLLECTION

    original_path = base.COLLECTION_PATH

    original_embed = base.embed_texts

    production_before = base.scroll_points(
        with_vectors=True
    )

    test_collection = (
        "cultureflow_sync_test_"
        + uuid.uuid4().hex[:12]
    )

    base.COLLECTION = test_collection

    base.COLLECTION_PATH = (
        "/collections/" + test_collection
    )

    embedding_calls = Counter()

    def counted_embed(texts):

        embedding_calls["documents"] += len(
            texts
        )

        return original_embed(texts)

    base.embed_texts = counted_embed

    created = False

    try:

        base.validate_model()

        base.ensure_collection()

        created = True

        # ==================================
        # TC01: Initial Load
        # ==================================

        print("\n===== TC01 INITIAL LOAD =====")

        events = [
            make_event(
                "TEST_A",
                "서울 무료 미술 전시",
                "마포구"
            ),
            make_event(
                "TEST_B",
                "현대미술 작품 전시",
                "종로구"
            ),
            make_event(
                "TEST_C",
                "도시 사진 전시",
                "중구"
            ),
            make_event(
                "TEST_D",
                "디자인 전시",
                "영등포구"
            )
        ]

        counts = sync.synchronize(
            build(events),
            no_change
        )

        assert_counts(counts, {
            "INSERT": 4,
            "VECTOR_UPDATE": 0,
            "PAYLOAD_UPDATE": 0,
            "DELETE": 0,
            "SKIP": 0
        })

        assert embedding_calls[
            "documents"
        ] == 4

        before = base.scroll_points(
            with_vectors=True
        )

        print("[PASS] TC01 Initial load")

        # ==================================
        # TC02: Mixed Changes
        # ==================================

        print("\n===== TC02 MIXED CHANGES =====")

        changed = copy.deepcopy(events)

        # A: 검색 텍스트 변경
        changed[0]["search_text"] = (
            "서울 현대 설치미술 특별전"
        )

        changed[0]["title"] = (
            changed[0]["search_text"]
        )

        changed[0]["source_hash"] = (
            base.hash_value(
                changed[0]["search_text"]
            )
        )

        # B: Payload만 변경
        changed[1]["district"] = "용산구"

        changed[1]["source_hash"] = (
            base.hash_value(
                changed[1]["district"]
            )
        )

        # C: 삭제
        changed = [
            event
            for event in changed
            if event["event_key"] != "TEST_C"
        ]

        # D: 변경 없음

        # E: 신규
        changed.append(
            make_event(
                "TEST_E",
                "무료 공공미술 전시",
                "성동구"
            )
        )

        embedding_calls.clear()

        counts = sync.synchronize(
            build(changed),
            no_change
        )

        assert_counts(counts, {
            "INSERT": 1,
            "VECTOR_UPDATE": 1,
            "PAYLOAD_UPDATE": 1,
            "DELETE": 1,
            "SKIP": 1
        })

        assert embedding_calls[
            "documents"
        ] == 2

        after = base.scroll_points(
            with_vectors=True
        )

        a = base.point_id("TEST_A")
        b = base.point_id("TEST_B")
        c = base.point_id("TEST_C")
        d = base.point_id("TEST_D")
        e = base.point_id("TEST_E")

        assert before[a]["vector"] != (
            after[a]["vector"]
        )

        assert before[b]["vector"] == (
            after[b]["vector"]
        )

        assert after[b]["payload"][
            "district"
        ] == "용산구"

        assert c not in after

        assert before[d] == after[d]

        assert e in after

        print("[PASS] TC02 All change types")

        # ==================================
        # TC03: Idempotent Replay
        # ==================================

        print("\n===== TC03 REPLAY =====")

        embedding_calls.clear()

        counts = sync.synchronize(
            build(changed),
            no_change
        )

        assert_counts(counts, {
            "INSERT": 0,
            "VECTOR_UPDATE": 0,
            "PAYLOAD_UPDATE": 0,
            "DELETE": 0,
            "SKIP": 4
        })

        assert embedding_calls[
            "documents"
        ] == 0

        assert after == base.scroll_points(
            with_vectors=True
        )

        print("[PASS] TC03 Replay")

        # ==================================
        # TC04: Empty Source Protection
        # ==================================

        print("\n===== TC04 EMPTY SOURCE =====")

        try:

            sync.synchronize(
                [],
                no_change
            )

        except ValueError as error:

            assert str(error) == (
                "EMPTY_SOURCE_DELETE_BLOCKED"
            )

        else:

            raise AssertionError(
                "EMPTY_SOURCE_NOT_BLOCKED"
            )

        assert after == base.scroll_points(
            with_vectors=True
        )

        print("[PASS] TC04 Empty source blocked")

        # ==================================
        # TC05: Metadata-only New Run
        # ==================================

        print("\n===== TC05 NEW GOLD RUN =====")

        new_run = copy.deepcopy(changed)

        for event in new_run:

            event["gold_run_id"] = (
                "TEST_RUN_002"
            )

        embedding_calls.clear()

        counts = sync.synchronize(
            build(new_run),
            no_change
        )

        assert_counts(counts, {
            "INSERT": 0,
            "VECTOR_UPDATE": 0,
            "PAYLOAD_UPDATE": 4,
            "DELETE": 0,
            "SKIP": 0
        })

        assert embedding_calls[
            "documents"
        ] == 0

        print("[PASS] TC05 No re-embedding")

        # ==================================
        # TC06: Delete Safety Guard
        # ==================================

        print("\n===== TC06 DELETE GUARD =====")

        snapshot = base.scroll_points(
            with_vectors=True
        )

        calls = Counter()

        def changed_source():

            calls["checks"] += 1

            if calls["checks"] == 2:

                raise RuntimeError(
                    "SOURCE_CHANGED"
                )

        reduced = new_run[:-1]

        try:

            sync.synchronize(
                build(reduced),
                changed_source
            )

        except RuntimeError as error:

            assert str(error) == (
                "SOURCE_CHANGED"
            )

        else:

            raise AssertionError(
                "DELETE_GUARD_FAILED"
            )

        assert snapshot == base.scroll_points(
            with_vectors=True
        )

        print("[PASS] TC06 Stale deletion blocked")

    finally:

        if created:

            base.qdrant(
                "DELETE",
                base.COLLECTION_PATH
            )

            print("[PASS] Test collection removed")

        base.COLLECTION = original_collection

        base.COLLECTION_PATH = original_path

        base.embed_texts = original_embed

        base.ollama(
            "POST",
            "/api/embed",
            {
                "model": base.EMBEDDING_MODEL,
                "keep_alive": 0
            }
        )

    production_after = base.scroll_points(
        with_vectors=True
    )

    assert production_before == production_after

    print("[PASS] Production collection unchanged")

    print("\n===== INCREMENTAL TEST SUMMARY =====")

    print("TEST_CASES: 6")

    print("PASSED: 6")

    print("FAILED: 0")

    print("PRODUCTION_MODIFIED: 0")

    print("[SUCCESS] Vector incremental tests")


if __name__ == "__main__":

    run_tests()
