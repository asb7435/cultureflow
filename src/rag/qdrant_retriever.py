import math

from datetime import date, datetime
from zoneinfo import ZoneInfo

import index_gold_events as base

from search_filters import SearchFilters


class QdrantRetriever:

    def __init__(self):

        base.validate_model()

        metadata = base.qdrant(
            "GET",
            base.COLLECTION_PATH
        )["result"]

        vectors = metadata[
            "config"
        ]["params"]["vectors"]

        if (
            vectors["size"] != base.VECTOR_SIZE
            or vectors["distance"].lower() != "cosine"
        ):

            raise RuntimeError(
                "INVALID_COLLECTION_SCHEMA"
            )

    # ======================================
    # 1. Search Input Validation
    # ======================================

    @staticmethod
    def validate_query(query, top_k):

        if (
            not isinstance(query, str)
            or not query.strip()
        ):

            raise ValueError("EMPTY_QUERY")

        if len(query) > 2000:

            raise ValueError("QUERY_TOO_LONG")

        if (
            type(top_k) is not int
            or not 1 <= top_k <= 100
        ):

            raise ValueError("INVALID_TOP_K")

        return query.strip()

    # ======================================
    # 2. Payload Filter
    # ======================================

    @staticmethod
    def build_filter(filters):

        if not isinstance(
            filters,
            SearchFilters
        ):

            raise TypeError("INVALID_FILTERS")

        must = []

        for field in (
            "district",
            "category",
            "price_type"
        ):

            value = getattr(filters, field)

            if value is not None:

                must.append({
                    "key": field,
                    "match": {
                        "value": value
                    }
                })

        if filters.max_budget is not None:

            must.append({
                "key": "is_price_searchable",
                "match": {
                    "value": True
                }
            })

            must.append({
                "should": [
                    {
                        "key": "price_type",
                        "match": {
                            "value": "FREE"
                        }
                    },
                    {
                        "must": [
                            {
                                "key": "price_type",
                                "match": {
                                    "value": "PAID"
                                }
                            },
                            {
                                "key": "max_price",
                                "range": {
                                    "lte": (
                                        filters.max_budget
                                    )
                                }
                            }
                        ]
                    }
                ]
            })

        return {"must": must}

    # ======================================
    # 3. Date Overlap
    # ======================================

    @staticmethod
    def matches_date(payload, filters, today):

        start = date.fromisoformat(
            payload["start_date"]
        )

        end = date.fromisoformat(
            payload["end_date"]
        )

        if end < today:

            return False

        if (
            filters.start_date is not None
            and end < filters.start_date
        ):

            return False

        if (
            filters.end_date is not None
            and start > filters.end_date
        ):

            return False

        return True

    # ======================================
    # 4. Candidate Selection
    # ======================================

    def candidates(
        self,
        filters,
        allowed_event_keys=None
    ):

        today = datetime.now(
            ZoneInfo("Asia/Seoul")
        ).date()

        payload_filter = self.build_filter(
            filters
        )

        if allowed_event_keys is not None:

            allowed_ids = sorted({
                base.point_id(key)
                for key in allowed_event_keys
            })

            if not allowed_ids:

                return {}

            payload_filter["must"].append({
                "has_id": allowed_ids
            })

        candidates = {}

        offset = None

        while True:

            body = {
                "limit": 64,
                "with_payload": True,
                "with_vector": False,
                "filter": payload_filter
            }

            if offset is not None:

                body["offset"] = offset

            result = base.qdrant(
                "POST",
                base.COLLECTION_PATH
                + "/points/scroll",
                body
            )["result"]

            for point in result["points"]:

                payload = point["payload"]

                key = str(point["id"])

                if key != base.point_id(
                    payload["event_key"]
                ):

                    raise RuntimeError(
                        "POINT_ID_MISMATCH"
                    )

                if (
                    payload.get("embedding_digest")
                    != base.EXPECTED_MODEL_DIGEST
                ):

                    raise RuntimeError(
                        "INDEX_MODEL_MISMATCH"
                    )

                if not self.matches_date(
                    payload,
                    filters,
                    today
                ):

                    continue

                if key in candidates:

                    raise RuntimeError(
                        "DUPLICATE_CANDIDATE"
                    )

                candidates[key] = payload

            offset = result["next_page_offset"]

            if offset is None:

                break

        return candidates

    # ======================================
    # 5. Semantic Search
    # ======================================

    def search(
        self,
        query,
        filters=None,
        top_k=5,
        allowed_event_keys=None,
        query_vector=None
    ):

        query = self.validate_query(
            query,
            top_k
        )

        if filters is None:

            filters = SearchFilters()

        candidates = self.candidates(
            filters,
            allowed_event_keys
        )

        if not candidates:

            return []

        if query_vector is None:

            base.validate_model()

            query_vector = base.embed_texts(
                [query]
            )[0]

        if (
            len(query_vector) != base.VECTOR_SIZE
            or not all(
                math.isfinite(value)
                for value in query_vector
            )
            or not any(query_vector)
        ):

            raise ValueError(
                "INVALID_QUERY_VECTOR"
            )

        limit = min(
            top_k,
            filters.limit,
            len(candidates)
        )

        result = base.qdrant(
            "POST",
            base.COLLECTION_PATH
            + "/points/query",
            {
                "query": query_vector,
                "filter": {
                    "must": [
                        {
                            "has_id": list(
                                candidates
                            )
                        }
                    ]
                },
                "params": {
                    "exact": True
                },
                "limit": limit,
                "with_payload": True,
                "with_vector": False
            }
        )["result"]["points"]

        output = []

        seen = set()

        previous_score = float("inf")

        for point in result:

            key = str(point["id"])

            score = float(point["score"])

            payload = point["payload"]

            if (
                key not in candidates
                or key in seen
            ):

                raise RuntimeError(
                    "INVALID_SEARCH_RESULT_ID"
                )

            if payload != candidates[key]:

                raise RuntimeError(
                    "INDEX_CHANGED_DURING_SEARCH"
                )

            if (
                not math.isfinite(score)
                or not -1.00001 <= score <= 1.00001
            ):

                raise RuntimeError(
                    "INVALID_COSINE_SCORE"
                )

            if score > previous_score + 1e-7:

                raise RuntimeError(
                    "INVALID_SCORE_ORDER"
                )

            previous_score = score

            seen.add(key)

            output.append({
                **payload,
                "point_id": key,
                "semantic_score": score,
                "semantic_rank": len(output) + 1
            })

        if len(output) != limit:

            raise RuntimeError(
                "SEARCH_RESULT_COUNT_MISMATCH"
            )

        return output
