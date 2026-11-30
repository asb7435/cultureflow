import copy
import uuid

from collections import Counter

from test_vector_incremental import (
    base,
    sync,
    make_event,
    build,
    no_change,
    assert_counts
)


class InjectedFailure(RuntimeError):
    pass


def main():

    original_collection = base.COLLECTION
    original_path = base.COLLECTION_PATH
    original_embed = base.embed_texts
    original_update = sync.update_payloads

    production_before = base.scroll_points(
        with_vectors=True
    )

    test_collection = (
        "cultureflow_recovery_test_"
        + uuid.uuid4().hex[:12]
    )

    base.COLLECTION = test_collection

    base.COLLECTION_PATH = (
        "/collections/" + test_collection
    )

    embedding_calls = Counter()

    created = False

    def counted_embed(texts):

        embedding_calls["documents"] += len(
            texts
        )

        return original_embed(texts)

    base.embed_texts = counted_embed

    try:

        base.validate_model()
        base.ensure_collection()

        created = True

        print("\n===== TC01 INITIAL STATE =====")

        events = [
            make_event(
                "RECOVERY_A",
                "서울 무료 미술 전시",
                "마포구"
            ),
            make_event(
                "RECOVERY_B",
                "현대미술 전시",
                "종로구"
            ),
            make_event(
                "RECOVERY_C",
                "도시 사진 전시",
                "중구"
            ),
            make_event(
                "RECOVERY_D",
                "공공 디자인 전시",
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

        before = base.scroll_points(
            with_vectors=True
        )

        assert len(before) == 4

        print("[PASS] Initial state")

        # ==================================
        # Prepare mixed changes
        # ==================================

        changed = copy.deepcopy(events)

        changed[0]["title"] = (
            "서울 현대 설치미술 특별전"
        )

        changed[0]["search_text"] = (
            changed[0]["title"]
        )

        changed[0]["source_hash"] = (
            base.hash_value(
                changed[0]["search_text"]
            )
        )

        changed[1]["district"] = "용산구"

        changed[1]["source_hash"] = (
            base.hash_value(
                changed[1]["district"]
            )
        )

        changed = [
            event
            for event in changed
            if event["event_key"]
            != "RECOVERY_C"
        ]

        changed.append(
            make_event(
                "RECOVERY_E",
                "무료 공공미술 특별전",
                "성동구"
            )
        )

        documents = build(changed)

        a = base.point_id("RECOVERY_A")
        b = base.point_id("RECOVERY_B")
        c = base.point_id("RECOVERY_C")
        d = base.point_id("RECOVERY_D")
        e = base.point_id("RECOVERY_E")

        # ==================================
        # TC02: Partial Write Failure
        # ==================================

        print(
            "\n===== TC02 PARTIAL WRITE FAILURE ====="
        )

        embedding_calls.clear()

        def fail_before_payload_update(
            documents
        ):

            raise InjectedFailure(
                "INJECTED_FAILURE_AFTER_UPSERT"
            )

        sync.update_payloads = (
            fail_before_payload_update
        )

        try:

            sync.synchronize(
                documents,
                no_change
            )

        except InjectedFailure as error:

            assert str(error) == (
                "INJECTED_FAILURE_AFTER_UPSERT"
            )

            print(
                "[PASS] Expected failure detected"
            )

        else:

            raise AssertionError(
                "FAILURE_NOT_INJECTED"
            )

        finally:

            sync.update_payloads = original_update

        partial = base.scroll_points(
            with_vectors=True
        )

        assert len(partial) == 5

        assert e in partial

        assert c in partial

        assert (
            partial[a]["vector"]
            != before[a]["vector"]
        )

        assert partial[b] == before[b]

        assert partial[d] == before[d]

        assert embedding_calls[
            "documents"
        ] == 2

        print("PARTIAL_POINT_COUNT:", len(partial))
        print("COMMITTED_VECTOR_WRITES: 2")
        print("PENDING_PAYLOAD_UPDATES: 1")
        print("PENDING_DELETES: 1")

        print("[PASS] Partial state verified")

        # ==================================
        # TC03: Recovery
        # ==================================

        print("\n===== TC03 RECOVERY =====")

        embedding_calls.clear()

        counts = sync.synchronize(
            documents,
            no_change
        )

        assert_counts(counts, {
            "INSERT": 0,
            "VECTOR_UPDATE": 0,
            "PAYLOAD_UPDATE": 1,
            "DELETE": 1,
            "SKIP": 3
        })

        assert embedding_calls[
            "documents"
        ] == 0

        recovered = base.scroll_points(
            with_vectors=True
        )

        assert len(recovered) == 4

        assert c not in recovered

        assert (
            recovered[b]["payload"]["district"]
            == "용산구"
        )

        assert (
            recovered[b]["vector"]
            == before[b]["vector"]
        )

        assert (
            recovered[a]["vector"]
            == partial[a]["vector"]
        )

        assert (
            recovered[e]["vector"]
            == partial[e]["vector"]
        )

        assert recovered[d] == before[d]

        base.reconcile(documents)

        print("RECOVERED_POINT_COUNT: 4")
        print("RECOVERY_RE_EMBEDDED: 0")

        print("[PASS] Partial write recovery")

        # ==================================
        # TC04: Replay After Recovery
        # ==================================

        print(
            "\n===== TC04 POST-RECOVERY REPLAY ====="
        )

        embedding_calls.clear()

        counts = sync.synchronize(
            documents,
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

        assert recovered == base.scroll_points(
            with_vectors=True
        )

        print("[PASS] Post-recovery idempotency")

    finally:

        sync.update_payloads = original_update

        base.embed_texts = original_embed

        try:

            if created:

                base.qdrant(
                    "DELETE",
                    base.COLLECTION_PATH
                )

                print(
                    "[PASS] Test collection removed"
                )

        finally:

            base.COLLECTION = original_collection

            base.COLLECTION_PATH = original_path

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

    print(
        "\n===== VECTOR RECOVERY SUMMARY ====="
    )

    print("TEST_CASES: 4")
    print("PASSED: 4")
    print("FAILED: 0")
    print("INJECTED_FAILURE: DETECTED")
    print("PARTIAL_POINT_COUNT: 5")
    print("RECOVERED_POINT_COUNT: 4")
    print("RECOVERY_RE_EMBEDDED: 0")
    print("POST_RECOVERY_REPLAY: PASS")

    print(
        "PRODUCTION_POINTS:",
        len(production_after)
    )

    print("PRODUCTION_MODIFIED: 0")

    print("[SUCCESS] Vector commit recovery")


if __name__ == "__main__":

    main()
