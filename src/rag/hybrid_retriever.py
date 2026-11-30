import time
import requests

from dataclasses import replace
from datetime import date, datetime

import index_gold_events as base

from search_filters import SearchFilters
from trino_retriever import TrinoRetriever
from qdrant_retriever import QdrantRetriever


class IndexConsistencyError(RuntimeError):
    pass


class HybridRetriever:

    def __init__(
        self,
        trino_retriever=None,
        qdrant_retriever=None
    ):

        self.trino = (
            trino_retriever
            if trino_retriever is not None
            else TrinoRetriever()
        )

        self.qdrant = qdrant_retriever

    # ======================================
    # 1. Utility
    # ======================================

    @staticmethod
    def normalize(value):

        if isinstance(value, (date, datetime)):
            return value.isoformat()

        return value

    @staticmethod
    def validate_top_k(top_k):

        if (
            type(top_k) is not int
            or not 1 <= top_k <= 100
        ):
            raise ValueError("INVALID_TOP_K")

    def get_qdrant(self):

        if self.qdrant is None:
            self.qdrant = QdrantRetriever()

        return self.qdrant

    # ======================================
    # 2. Source Validation
    # ======================================

    def validate_index(
        self,
        source_rows,
        candidates
    ):

        expected = {
            base.point_id(row["event_key"]): row
            for row in source_rows
        }

        missing = set(expected) - set(candidates)

        extra = set(candidates) - set(expected)

        if missing or extra:

            raise IndexConsistencyError(
                "INDEX_CANDIDATE_MISMATCH"
            )

        for key, source in expected.items():

            payload = candidates[key]

            for field, value in source.items():

                if payload.get(field) != (
                    self.normalize(value)
                ):

                    raise IndexConsistencyError(
                        "INDEX_PAYLOAD_MISMATCH"
                    )

    # ======================================
    # 3. Result Construction
    # ======================================

    @staticmethod
    def build_response(
        mode,
        rows,
        candidate_count,
        started,
        fallback_reason=None
    ):

        return {
            "retrieval_mode": mode,
            "fallback_reason": fallback_reason,
            "candidate_count": candidate_count,
            "result_count": len(rows),
            "duration_ms": round(
                (time.monotonic() - started)
                * 1000,
                2
            ),
            "results": rows
        }

    def fallback(
        self,
        source_rows,
        top_k,
        started,
        reason
    ):

        results = []

        for rank, source in enumerate(
            source_rows[:top_k],
            start=1
        ):

            results.append({
                **source,
                "semantic_score": None,
                "semantic_rank": None,
                "retrieval_rank": rank
            })

        return self.build_response(
            mode="STRUCTURED_FALLBACK",
            rows=results,
            candidate_count=len(source_rows),
            started=started,
            fallback_reason=reason
        )

    # ======================================
    # 4. Hybrid Retrieval
    # ======================================

    def search(
        self,
        query,
        filters=None,
        top_k=5,
        allow_fallback=True
    ):

        started = time.monotonic()

        self.validate_top_k(top_k)

        query = QdrantRetriever.validate_query(
            query,
            top_k
        )

        if filters is None:
            filters = SearchFilters()

        if not isinstance(filters, SearchFilters):
            raise TypeError("INVALID_FILTERS")

        if type(allow_fallback) is not bool:
            raise ValueError("INVALID_FALLBACK_FLAG")

        result_limit = min(
            top_k,
            filters.limit
        )

        # 검색 결과 제한과 후보 조회 제한을 분리한다.
        candidate_filters = replace(
            filters,
            limit=1000
        )

        source_rows = self.trino.search(
            candidate_filters
        )

        if len(source_rows) >= 1000:

            raise RuntimeError(
                "CANDIDATE_LIMIT_REACHED"
            )

        if not source_rows:

            return self.build_response(
                mode="EMPTY",
                rows=[],
                candidate_count=0,
                started=started
            )

        allowed_keys = [
            row["event_key"]
            for row in source_rows
        ]

        source_by_key = {
            row["event_key"]: row
            for row in source_rows
        }

        try:

            qdrant = self.get_qdrant()

            candidates = qdrant.candidates(
                candidate_filters,
                allowed_event_keys=allowed_keys
            )

            self.validate_index(
                source_rows,
                candidates
            )

            semantic_results = qdrant.search(
                query,
                filters=candidate_filters,
                top_k=result_limit,
                allowed_event_keys=allowed_keys
            )

            if len(semantic_results) != min(
                result_limit,
                len(source_rows)
            ):

                raise IndexConsistencyError(
                    "SEMANTIC_RESULT_COUNT_MISMATCH"
                )

            results = []
            seen = set()

            for rank, item in enumerate(
                semantic_results,
                start=1
            ):

                key = item["event_key"]

                if (
                    key not in source_by_key
                    or key in seen
                ):

                    raise IndexConsistencyError(
                        "INVALID_SEMANTIC_EVENT"
                    )

                source = source_by_key[key]

                for field, value in source.items():

                    if item.get(field) != (
                        self.normalize(value)
                    ):

                        raise IndexConsistencyError(
                            "SEMANTIC_PAYLOAD_MISMATCH"
                        )

                seen.add(key)

                # 업무 데이터는 Trino 결과를 사용한다.
                results.append({
                    **source,
                    "semantic_score":
                        item["semantic_score"],
                    "semantic_rank":
                        item["semantic_rank"],
                    "retrieval_rank": rank
                })

            return self.build_response(
                mode="HYBRID",
                rows=results,
                candidate_count=len(source_rows),
                started=started
            )

        except (
            requests.RequestException,
            IndexConsistencyError,
            RuntimeError
        ) as error:

            if not allow_fallback:
                raise

            return self.fallback(
                source_rows,
                result_limit,
                started,
                type(error).__name__
            )
