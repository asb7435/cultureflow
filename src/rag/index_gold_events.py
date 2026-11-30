import os
import hashlib
import json
import math
import time
import uuid

from datetime import datetime, timezone

import requests


OLLAMA_URL = os.getenv(
    "CULTUREFLOW_OLLAMA_URL",
    "http://127.0.0.1:11435"
).rstrip("/")

QDRANT_URL = os.getenv(
    "CULTUREFLOW_QDRANT_URL",
    "http://127.0.0.1:16333"
).rstrip("/")

COLLECTION = "cultureflow_events_v1"

EMBEDDING_MODEL = "bge-m3:latest"

EXPECTED_MODEL_DIGEST = (
    "7907646426070047a77226ac3e684fbbe"
    "8410524f7b4a74d02837e43f2146bab"
)

VECTOR_SIZE = 1024

BATCH_SIZE = 16

NAMESPACE = uuid.uuid5(
    uuid.NAMESPACE_URL,
    "cultureflow:event"
)

COLLECTION_PATH = (
    f"/collections/{COLLECTION}"
)

SESSION = requests.Session()


# ==========================================
# 1. HTTP API
# ==========================================

def request(method, url, payload=None, timeout=60):

    response = SESSION.request(
        method=method,
        url=url,
        json=payload,
        timeout=timeout
    )

    response.raise_for_status()

    return response.json()


def qdrant(method, path, payload=None):

    return request(
        method,
        QDRANT_URL + path,
        payload
    )


def ollama(method, path, payload=None):

    return request(
        method,
        OLLAMA_URL + path,
        payload,
        timeout=300
    )


# ==========================================
# 2. Hash and Point ID
# ==========================================

def hash_value(value):

    serialized = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()


def point_id(event_key):

    return str(
        uuid.uuid5(
            NAMESPACE,
            event_key
        )
    )


# ==========================================
# 3. Model Version Validation
# ==========================================

def validate_model():

    models = ollama(
        "GET",
        "/api/tags"
    )["models"]

    matches = [
        item for item in models
        if item["name"] == EMBEDDING_MODEL
    ]

    assert len(matches) == 1

    digest = matches[0]["digest"]

    assert digest == EXPECTED_MODEL_DIGEST, (
        "EMBEDDING_MODEL_DIGEST_CHANGED"
    )

    print("EMBEDDING_MODEL:", EMBEDDING_MODEL)
    print("EMBEDDING_DIGEST:", digest)

    print("[PASS] Model version validation")

    return digest


# ==========================================
# 4. Read Gold Data
# ==========================================

def read_gold_events():

    sql = """
SELECT
    JSON_OBJECT(
        'event_key': event_key,
        'title': title,
        'district': district,
        'category': category,
        'venue': venue,
        'start_date': CAST(start_date AS VARCHAR),
        'end_date': CAST(end_date AS VARCHAR),
        'price_type': price_type,
        'min_price': min_price,
        'max_price': max_price,
        'fee_text': fee_text,
        'is_price_searchable': is_price_searchable,
        'event_status': event_status,
        'official_url': official_url,
        'source_url': source_url,
        'search_text': search_text,
        'source_hash': source_hash,
        'as_of_date': CAST(as_of_date AS VARCHAR),
        'gold_run_id': gold_run_id
        NULL ON NULL
    )
FROM cultureflow.gold.event_recommendation
ORDER BY event_key
"""

    import trino

    host = os.getenv(
        "CULTUREFLOW_TRINO_HOST",
        "127.0.0.1"
    )

    port = int(
        os.getenv(
            "CULTUREFLOW_TRINO_PORT",
            "18080"
        )
    )

    connection = trino.dbapi.connect(
        host=host,
        port=port,
        user="cultureflow",
        catalog="cultureflow",
        schema="gold",
        http_scheme="http",
        request_timeout=30
    )

    cursor = None

    try:

        cursor = connection.cursor()

        cursor.execute(sql)

        events = []

        for row in cursor.fetchall():

            assert len(row) == 1, (
                "INVALID_GOLD_RESULT"
            )

            events.append(
                json.loads(row[0])
            )

    finally:

        try:

            if cursor is not None:
                cursor.close()

        finally:

            connection.close()

    assert events, "EMPTY_GOLD_SOURCE"

    keys = [
        row["event_key"]
        for row in events
    ]

    assert all(keys)

    assert len(keys) == len(set(keys)), (
        "DUPLICATE_EVENT_KEYS"
    )

    assert all(
        isinstance(row["search_text"], str)
        and row["search_text"].strip()
        for row in events
    ), "EMPTY_SEARCH_TEXT"

    dates = {
        row["as_of_date"]
        for row in events
    }

    runs = {
        row["gold_run_id"]
        for row in events
    }

    assert len(dates) == 1, (
        "MIXED_SOURCE_DATES"
    )

    assert len(runs) == 1 and None not in runs, (
        "MIXED_OR_MISSING_GOLD_RUN_IDS"
    )

    print("SOURCE_ROWS:", len(events))

    print("SOURCE_UNIQUE_KEYS:", len(set(keys)))

    print("SOURCE_AS_OF_DATE:", next(iter(dates)))

    print("SOURCE_GOLD_RUN_ID:", next(iter(runs)))

    print("[PASS] Gold source validation")

    return events


# ==========================================
# 5. Build Documents
# ==========================================

def build_documents(events, digest):

    indexed_at = datetime.now(
        timezone.utc
    ).isoformat()

    documents = []

    for event in events:

        payload = dict(event)

        content_hash = hash_value({
            key: value
            for key, value in event.items()
            if key not in {
                "gold_run_id",
                "as_of_date"
            }
        })

        embedding_hash = hash_value({
            "text": event["search_text"],
            "model_digest": digest,
            "dimension": VECTOR_SIZE
        })

        payload.update({
            "content_hash": content_hash,
            "embedding_hash": embedding_hash,
            "embedding_model": EMBEDDING_MODEL,
            "embedding_digest": digest,
            "indexed_at": indexed_at
        })

        documents.append({
            "id": point_id(event["event_key"]),
            "payload": payload
        })

    assert len(documents) == len({
        document["id"]
        for document in documents
    })

    print("DOCUMENT_COUNT:", len(documents))

    print("[PASS] Document construction")

    return documents


# ==========================================
# 6. Collection Setup
# ==========================================

def ensure_collection():

    collections = qdrant(
        "GET",
        "/collections"
    )["result"]["collections"]

    names = {
        item["name"]
        for item in collections
    }

    if COLLECTION not in names:

        qdrant(
            "PUT",
            COLLECTION_PATH,
            {
                "vectors": {
                    "size": VECTOR_SIZE,
                    "distance": "Cosine"
                },
                "shard_number": 1,
                "replication_factor": 1
            }
        )

        print("COLLECTION_CREATED:", COLLECTION)

    else:

        print("COLLECTION_EXISTS:", COLLECTION)

    metadata = qdrant(
        "GET",
        COLLECTION_PATH
    )["result"]

    vectors = metadata[
        "config"
    ]["params"]["vectors"]

    assert vectors["size"] == VECTOR_SIZE

    assert vectors["distance"].lower() == "cosine"

    print("VECTOR_SIZE:", vectors["size"])

    print("DISTANCE:", vectors["distance"])

    print("[PASS] Collection schema")


# ==========================================
# 7. Payload Indexes
# ==========================================

def create_payload_indexes():

    indexes = {
        "event_key": "keyword",
        "district": "keyword",
        "category": "keyword",
        "price_type": "keyword",
        "event_status": "keyword",
        "min_price": "integer",
        "max_price": "integer",
        "is_price_searchable": "bool"
    }

    metadata = qdrant(
        "GET",
        COLLECTION_PATH
    )["result"]

    existing = metadata.get(
        "payload_schema", {}
    )

    for field, schema in indexes.items():

        if field in existing:

            assert (
                existing[field]["data_type"]
                == schema
            ), field

            continue

        qdrant(
            "PUT",
            COLLECTION_PATH + "/index?wait=true",
            {
                "field_name": field,
                "field_schema": schema
            }
        )

    actual = qdrant(
        "GET",
        COLLECTION_PATH
    )["result"]["payload_schema"]

    for field, schema in indexes.items():

        assert actual[field]["data_type"] == schema

    print("PAYLOAD_INDEX_COUNT:", len(indexes))

    print("[PASS] Payload indexes")


# ==========================================
# 8. Read Existing Points
# ==========================================

def scroll_points(with_vectors=False):

    points = {}

    offset = None

    while True:

        payload = {
            "limit": 64,
            "with_payload": True,
            "with_vector": with_vectors
        }

        if offset is not None:

            payload["offset"] = offset

        result = qdrant(
            "POST",
            COLLECTION_PATH + "/points/scroll",
            payload
        )["result"]

        for point in result["points"]:

            key = str(point["id"])

            assert key not in points

            points[key] = point

        offset = result["next_page_offset"]

        if offset is None:

            break

    return points


# ==========================================
# 9. Generate Embeddings
# ==========================================

def embed_texts(texts):

    result = ollama(
        "POST",
        "/api/embed",
        {
            "model": EMBEDDING_MODEL,
            "input": texts,
            "truncate": False,
            "keep_alive": "60s"
        }
    )

    vectors = result["embeddings"]

    assert len(vectors) == len(texts)

    for vector in vectors:

        assert len(vector) == VECTOR_SIZE

        assert all(
            math.isfinite(value)
            for value in vector
        )

        norm = math.sqrt(
            sum(value * value for value in vector)
        )

        assert norm > 0

    return vectors


# ==========================================
# 10. Initial Indexing
# ==========================================

def index_documents(documents):

    expected_ids = {
        document["id"]
        for document in documents
    }

    existing = scroll_points()

    stale_ids = set(existing) - expected_ids

    assert not stale_ids, (
        "STALE_POINTS_DETECTED: "
        "Run incremental synchronization "
        "before rebuilding this collection"
    )

    print("BEFORE_COUNT:", len(existing))

    pending = []

    skipped = 0

    for document in documents:

        old = existing.get(document["id"])

        if old is not None:

            old_payload = old["payload"]

            same_content = all(
                old_payload.get(key)
                == document["payload"][key]
                for key in (
                    "content_hash",
                    "embedding_hash",
                    "gold_run_id",
                    "as_of_date"
                )
            )

            if same_content:

                skipped += 1

                continue

        pending.append(document)

    print("PENDING_COUNT:", len(pending))

    print("SKIP_COUNT:", skipped)

    inserted = 0

    updated = 0

    started = time.monotonic()

    total_batches = (
        len(pending) + BATCH_SIZE - 1
    ) // BATCH_SIZE

    for start in range(
        0,
        len(pending),
        BATCH_SIZE
    ):

        batch = pending[
            start:start + BATCH_SIZE
        ]

        vectors = embed_texts([
            document["payload"]["search_text"]
            for document in batch
        ])

        points = []

        for document, vector in zip(
            batch, vectors
        ):

            points.append({
                "id": document["id"],
                "payload": document["payload"],
                "vector": vector
            })

        response = qdrant(
            "PUT",
            COLLECTION_PATH + "/points?wait=true",
            {
                "points": points
            }
        )

        assert (
            response["result"]["status"]
            == "completed"
        ), response

        for document in batch:

            if document["id"] in existing:

                updated += 1

            else:

                inserted += 1

        print(
            "BATCH:",
            start // BATCH_SIZE + 1,
            "/",
            total_batches,
            "| PROCESSED:",
            inserted + updated,
            "/",
            len(pending)
        )

    duration = time.monotonic() - started

    print("INSERTED:", inserted)

    print("UPDATED:", updated)

    print("SKIPPED:", skipped)

    print("INDEXING_SECONDS:", round(duration, 3))

    assert (
        inserted + updated + skipped
        == len(documents)
    )

    return inserted, updated, skipped


# ==========================================
# 11. Reconciliation
# ==========================================

def reconcile(documents):

    actual = scroll_points(
        with_vectors=True
    )

    expected = {
        document["id"]: document["payload"]
        for document in documents
    }

    missing = set(expected) - set(actual)

    extra = set(actual) - set(expected)

    assert not missing, missing

    assert not extra, extra

    mismatches = []

    invalid_vectors = []

    for key, payload in expected.items():

        current = actual[key]["payload"]

        expected_fields = {
            field: value
            for field, value in payload.items()
            if field != "indexed_at"
        }

        actual_fields = {
            field: value
            for field, value in current.items()
            if field != "indexed_at"
        }

        if expected_fields != actual_fields:

            mismatches.append(key)

        vector = actual[key]["vector"]

        if (
            not isinstance(vector, list)
            or len(vector) != VECTOR_SIZE
            or not all(
                math.isfinite(value)
                for value in vector
            )
            or not any(vector)
        ):

            invalid_vectors.append(key)

    assert not mismatches, mismatches

    assert not invalid_vectors, invalid_vectors

    exact_count = qdrant(
        "POST",
        COLLECTION_PATH + "/points/count",
        {
            "exact": True
        }
    )["result"]["count"]

    assert exact_count == len(expected)

    print("EXPECTED_COUNT:", len(expected))

    print("ACTUAL_COUNT:", exact_count)

    print("MISSING_POINTS:", len(missing))

    print("EXTRA_POINTS:", len(extra))

    print("PAYLOAD_MISMATCHES:", len(mismatches))

    print(
        "INVALID_VECTORS:",
        len(invalid_vectors)
    )

    print("[PASS] Full index reconciliation")

    return exact_count


# ==========================================
# 12. Semantic Search Smoke Test
# ==========================================

def test_search():

    query = "서울에서 무료로 볼 수 있는 미술 전시"

    vector = embed_texts([query])[0]

    result = qdrant(
        "POST",
        COLLECTION_PATH + "/points/query",
        {
            "query": vector,
            "limit": 5,
            "with_payload": True,
            "filter": {
                "must": [
                    {
                        "key": "price_type",
                        "match": {
                            "value": "FREE"
                        }
                    },
                    {
                        "key": "category",
                        "match": {
                            "value": "전시/미술"
                        }
                    }
                ]
            }
        }
    )["result"]["points"]

    assert result, "EMPTY_SEARCH_RESULT"

    print("QUERY:", query)

    for rank, point in enumerate(
        result,
        start=1
    ):

        payload = point["payload"]

        assert payload["price_type"] == "FREE"

        assert payload["category"] == "전시/미술"

        print(
            f"RANK: {rank}",
            "| SCORE:",
            round(point["score"], 6),
            "| EVENT:",
            payload["event_key"],
            "| TITLE:",
            payload["title"]
        )

    print("[PASS] Semantic search with filters")


# ==========================================
# 13. Main
# ==========================================

def main():

    print("===== MODEL VALIDATION =====")

    digest = validate_model()

    print("\n===== SOURCE EXTRACTION =====")

    events = read_gold_events()

    documents = build_documents(
        events,
        digest
    )

    print("\n===== COLLECTION SETUP =====")

    ensure_collection()

    create_payload_indexes()

    try:

        print("\n===== VECTOR INDEXING =====")

        inserted, updated, skipped = (
            index_documents(documents)
        )

        print("\n===== RECONCILIATION =====")

        count = reconcile(documents)

        print("\n===== SEARCH VALIDATION =====")

        test_search()

        print("\n===== REPLAY VALIDATION =====")

        replay = index_documents(documents)

        assert replay == (
            0,
            0,
            len(documents)
        ), replay

        print("[PASS] Idempotent replay")

        print("\n===== INDEXING SUMMARY =====")

        print("COLLECTION:", COLLECTION)

        print("SOURCE_ROWS:", len(events))

        print("VECTOR_POINTS:", count)

        print("VECTOR_DIMENSION:", VECTOR_SIZE)

        print("INSERTED:", inserted)

        print("UPDATED:", updated)

        print("SKIPPED:", skipped)

        print("REPLAY_INSERTED: 0")

        print("REPLAY_UPDATED: 0")

        print("REPLAY_SKIPPED:", len(documents))

        print("DATA_RECONCILIATION: PASS")

        print("SEMANTIC_SEARCH: PASS")

    finally:

        ollama(
            "POST",
            "/api/embed",
            {
                "model": EMBEDDING_MODEL,
                "keep_alive": 0
            }
        )

        print("[PASS] Embedding unload requested")

    print("[SUCCESS] Gold vector indexing")


if __name__ == "__main__":

    main()
