import os
import fcntl
import math
import time

from collections import Counter
from pathlib import Path

import index_gold_events as base


LOCK_PATH = Path(
    os.getenv(
        "CULTUREFLOW_VECTOR_LOCK_PATH",
        str(
            Path(__file__).resolve().parents[2]
            / "docs/profiling/.vector_sync.lock"
        )
    )
).resolve()

OPERATIONS = (
    "INSERT",
    "VECTOR_UPDATE",
    "PAYLOAD_UPDATE",
    "DELETE",
    "SKIP"
)


# ==========================================
# 1. Validation
# ==========================================

def business_payload(payload):

    return {
        key: value
        for key, value in payload.items()
        if key != "indexed_at"
    }


def valid_vector(vector):

    return (
        isinstance(vector, list)
        and len(vector) == base.VECTOR_SIZE
        and all(
            math.isfinite(value)
            for value in vector
        )
        and any(vector)
    )


def validate_documents(documents):

    if not documents:
        raise ValueError(
            "EMPTY_SOURCE_DELETE_BLOCKED"
        )

    ids = [
        document["id"]
        for document in documents
    ]

    assert len(ids) == len(set(ids))

    for document in documents:

        payload = document["payload"]

        assert document["id"] == base.point_id(
            payload["event_key"]
        )

        assert (
            payload["embedding_digest"]
            == base.EXPECTED_MODEL_DIGEST
        )

        assert payload["search_text"].strip()

    print("[PASS] Source document validation")


# ==========================================
# 2. Change Classification
# ==========================================

def plan_changes(documents, existing):

    validate_documents(documents)

    plan = {
        operation: []
        for operation in OPERATIONS
    }

    expected = {
        document["id"]: document
        for document in documents
    }

    for key, document in expected.items():

        old = existing.get(key)

        if old is None:

            plan["INSERT"].append(document)

            continue

        current = old["payload"]

        target = document["payload"]

        if (
            current.get("embedding_hash")
            != target["embedding_hash"]
            or current.get("embedding_digest")
            != target["embedding_digest"]
            or not valid_vector(
                old.get("vector")
            )
        ):

            plan["VECTOR_UPDATE"].append(
                document
            )

        elif (
            business_payload(current)
            != business_payload(target)
        ):

            plan["PAYLOAD_UPDATE"].append(
                document
            )

        else:

            plan["SKIP"].append(document)

    plan["DELETE"] = sorted(
        set(existing) - set(expected)
    )

    return plan


# ==========================================
# 3. Qdrant Write Operations
# ==========================================

def completed(response):

    assert (
        response["result"]["status"]
        == "completed"
    ), response


def upsert_vectors(documents):

    embedded = 0

    for start in range(
        0,
        len(documents),
        base.BATCH_SIZE
    ):

        batch = documents[
            start:start + base.BATCH_SIZE
        ]

        vectors = base.embed_texts([
            document["payload"]["search_text"]
            for document in batch
        ])

        points = []

        for document, vector in zip(
            batch,
            vectors
        ):

            points.append({
                "id": document["id"],
                "payload": document["payload"],
                "vector": vector
            })

        response = base.qdrant(
            "PUT",
            base.COLLECTION_PATH
            + "/points?wait=true",
            {"points": points}
        )

        completed(response)

        embedded += len(points)

    return embedded


def update_payloads(documents):

    for document in documents:

        response = base.qdrant(
            "PUT",
            base.COLLECTION_PATH
            + "/points/payload?wait=true",
            {
                "payload": document["payload"],
                "points": [
                    document["id"]
                ]
            }
        )

        completed(response)


def delete_points(ids):

    for start in range(0, len(ids), 64):

        batch = ids[start:start + 64]

        response = base.qdrant(
            "POST",
            base.COLLECTION_PATH
            + "/points/delete?wait=true",
            {
                "points": batch
            }
        )

        completed(response)


# ==========================================
# 4. Verify Vector Preservation
# ==========================================

def validate_preserved_vectors(
    documents,
    existing,
    actual
):

    for document in documents:

        key = document["id"]

        assert (
            existing[key]["vector"]
            == actual[key]["vector"]
        ), (
            "UNEXPECTED_VECTOR_CHANGE",
            key
        )

    print(
        "PRESERVED_VECTORS:",
        len(documents)
    )

    print("[PASS] Unchanged vector preservation")


# ==========================================
# 5. Incremental Synchronization
# ==========================================

def synchronize(
    documents,
    verify_source
):

    started = time.monotonic()

    existing = base.scroll_points(
        with_vectors=True
    )

    plan = plan_changes(
        documents,
        existing
    )

    counts = {
        operation: len(items)
        for operation, items in plan.items()
    }

    print("BEFORE_COUNT:", len(existing))

    for operation in OPERATIONS:

        print(
            operation + "_COUNT:",
            counts[operation]
        )

    # 쓰기 시작 전 원천 일관성 확인
    verify_source()

    embedded = upsert_vectors(
        plan["INSERT"]
        + plan["VECTOR_UPDATE"]
    )

    update_payloads(
        plan["PAYLOAD_UPDATE"]
    )

    # 삭제 직전 원천을 다시 확인한다.
    verify_source()

    if plan["DELETE"]:

        delete_points(
            plan["DELETE"]
        )

    assert embedded == (
        counts["INSERT"]
        + counts["VECTOR_UPDATE"]
    )

    actual_count = base.reconcile(
        documents
    )

    actual = base.scroll_points(
        with_vectors=True
    )

    validate_preserved_vectors(
        plan["PAYLOAD_UPDATE"]
        + plan["SKIP"],
        existing,
        actual
    )

    verify_source()

    print(
        "AFTER_COUNT:",
        actual_count
    )

    print(
        "RE_EMBEDDED:",
        embedded
    )

    print(
        "SYNC_SECONDS:",
        round(
            time.monotonic() - started,
            3
        )
    )

    print("[PASS] Incremental synchronization")

    return counts


# ==========================================
# 6. Gold Consistency Guard
# ==========================================

def source_fingerprint(events):

    return base.hash_value(
        sorted(
            events,
            key=lambda event:
                event["event_key"]
        )
    )


def sync_production():

    LOCK_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with LOCK_PATH.open("a+") as lock:

        try:

            fcntl.flock(
                lock,
                fcntl.LOCK_EX
                | fcntl.LOCK_NB
            )

        except BlockingIOError:

            raise RuntimeError(
                "VECTOR_SYNC_ALREADY_RUNNING"
            )

        digest = base.validate_model()

        events = base.read_gold_events()

        fingerprint = source_fingerprint(
            events
        )

        documents = base.build_documents(
            events,
            digest
        )

        def verify_source():

            current = base.read_gold_events()

            assert source_fingerprint(
                current
            ) == fingerprint, (
                "GOLD_SOURCE_CHANGED_DURING_SYNC"
            )

        base.ensure_collection()

        base.create_payload_indexes()

        try:

            counts = synchronize(
                documents,
                verify_source
            )

            print(
                "PRODUCTION_COUNTS:",
                counts
            )

        finally:

            base.ollama(
                "POST",
                "/api/embed",
                {
                    "model": base.EMBEDDING_MODEL,
                    "keep_alive": 0
                }
            )

        print("[SUCCESS] Production vector sync")

        return counts


if __name__ == "__main__":

    sync_production()
