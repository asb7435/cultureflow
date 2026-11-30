import math

from dataclasses import dataclass, replace

from search_filters import SearchFilters
from hybrid_retriever import HybridRetriever
from feature_repository import FeatureRepository


@dataclass(frozen=True)
class RankingWeights:

    semantic: float = 0.7
    preference: float = 0.2
    engagement: float = 0.1

    def __post_init__(self):

        values = (
            self.semantic,
            self.preference,
            self.engagement
        )

        if not all(
            type(value) in (int, float)
            and math.isfinite(value)
            and 0 <= value <= 1
            for value in values
        ):
            raise ValueError(
                "INVALID_RANKING_WEIGHTS"
            )

        if not math.isclose(
            sum(values),
            1.0,
            abs_tol=1e-9
        ):
            raise ValueError(
                "INVALID_WEIGHT_SUM"
            )


class PersonalizedRanker:

    def __init__(
        self,
        hybrid=None,
        repository=None,
        weights=None
    ):

        self.hybrid = (
            hybrid
            if hybrid is not None
            else HybridRetriever()
        )

        self.repository = (
            repository
            if repository is not None
            else FeatureRepository()
        )

        self.weights = (
            weights
            if weights is not None
            else RankingWeights()
        )

    @staticmethod
    def behavior_weight(row):

        values = [
            row["view_count"],
            row["click_count"],
            row["current_favorite_count"]
        ]

        if any(value < 0 for value in values):
            raise RuntimeError(
                "NEGATIVE_BEHAVIOR_COUNT"
            )

        return (
            values[0]
            + 2 * values[1]
            + 3 * values[2]
        )

    def normalize_preferences(self, preferences):

        weighted = {}

        totals = {}

        for key, row in preferences.items():

            value = self.behavior_weight(row)

            weighted[key] = value

            dimension = key[0]

            totals[dimension] = (
                totals.get(dimension, 0)
                + value
            )

        return {
            key: (
                value / totals[key[0]]
                if totals[key[0]] > 0
                else 0.0
            )
            for key, value in weighted.items()
        }

    @staticmethod
    def semantic_score(row):

        value = row.get("semantic_score")

        if value is None:
            return None

        if not math.isfinite(value):
            raise ValueError(
                "INVALID_SEMANTIC_SCORE"
            )

        # Cosine [-1, 1] -> [0, 1]
        return min(
            1.0,
            max(0.0, (value + 1.0) / 2.0)
        )

    @staticmethod
    def preference_score(
        row,
        user,
        normalized
    ):

        if user is None:
            return 0.0

        district = row.get("district")
        category = row.get("category")

        district_score = normalized.get(
            ("DISTRICT", district),
            0.0
        )

        category_score = normalized.get(
            ("CATEGORY", category),
            0.0
        )

        # 등록 선호 지역은 행동 이력이 없는
        # 지역 선호도의 보조 신호로 사용한다.
        has_district_history = any(
            key[0] == "DISTRICT" and value > 0
            for key, value in normalized.items()
        )

        if (
            not has_district_history
            and district
            and district == user.get(
                "preferred_district"
            )
        ):
            district_score = 1.0

        return (
            0.5 * district_score
            + 0.5 * category_score
        )

    def engagement_scores(
        self,
        engagement
    ):

        weighted = {
            key: math.log1p(
                self.behavior_weight(row)
            )
            for key, row in engagement.items()
        }

        maximum = max(
            weighted.values(),
            default=0.0
        )

        return {
            key: (
                value / maximum
                if maximum > 0
                else 0.0
            )
            for key, value in weighted.items()
        }

    def rank(
        self,
        rows,
        user,
        preferences,
        engagement
    ):

        normalized = (
            self.normalize_preferences(
                preferences
            )
        )

        popularity = (
            self.engagement_scores(
                engagement
            )
        )

        output = []

        for row in rows:

            semantic = self.semantic_score(row)

            preference = self.preference_score(
                row,
                user,
                normalized
            )

            event_score = popularity.get(
                row["event_key"],
                0.0
            )

            # 의미 검색 장애 시 가짜 점수를
            # 생성하지 않고 기존 SQL 순서를 유지한다.
            if semantic is None:

                final_score = None

            else:

                final_score = (
                    self.weights.semantic * semantic
                    + self.weights.preference * preference
                    + self.weights.engagement * event_score
                )

            reasons = []

            if (
                semantic is not None
                and semantic > 0
            ):
                reasons.append(
                    "SEMANTIC_MATCH"
                )

            if preference > 0:
                reasons.append(
                    "USER_PREFERENCE_MATCH"
                )

            if event_score > 0:
                reasons.append(
                    "EVENT_ENGAGEMENT"
                )

            output.append({
                **row,
                "normalized_semantic_score":
                    semantic,
                "preference_score":
                    preference,
                "engagement_score":
                    event_score,
                "recommendation_score":
                    final_score,
                "recommendation_reasons":
                    reasons
            })

        if all(
            row["recommendation_score"]
            is not None
            for row in output
        ):

            output.sort(
                key=lambda row: (
                    -row["recommendation_score"],
                    -row["semantic_score"],
                    row["event_key"]
                )
            )

        for rank, row in enumerate(
            output,
            start=1
        ):
            row["recommendation_rank"] = rank

        return output

    def recommend(
        self,
        query,
        filters=None,
        user_id=None,
        top_k=5
    ):

        FeatureRepository.validate_user_id(
            user_id
        )

        if (
            type(top_k) is not int
            or not 1 <= top_k <= 20
        ):
            raise ValueError(
                "INVALID_RECOMMENDATION_LIMIT"
            )

        if filters is None:
            filters = SearchFilters()

        final_limit = min(
            top_k,
            filters.limit
        )

        # 최종 추천 개수보다 많은 후보를
        # 의미 검색하여 재정렬할 여지를 확보한다.
        pool_size = min(
            100,
            max(20, final_limit * 5)
        )

        retrieval = self.hybrid.search(
            query,
            filters=replace(
                filters,
                limit=pool_size
            ),
            top_k=pool_size
        )

        rows = retrieval["results"]

        if not rows:

            return {
                **retrieval,
                "personalization_mode": "EMPTY",
                "rerank_candidate_count": 0
            }

        user = None
        preferences = {}

        feature_status = "AVAILABLE"

        try:

            user = self.repository.get_user(
                user_id
            )

            if user is not None:

                preferences = (
                    self.repository.get_preferences(
                        user_id
                    )
                )

            engagement = (
                self.repository.get_engagement(
                    [
                        row["event_key"]
                        for row in rows
                    ]
                )
            )

        except Exception:

            user = None
            preferences = {}
            engagement = {}
            feature_status = "UNAVAILABLE"

        ranked = self.rank(
            rows,
            user,
            preferences,
            engagement
        )

        if retrieval["retrieval_mode"] == (
            "STRUCTURED_FALLBACK"
        ):

            mode = "STRUCTURED_FALLBACK"

        elif feature_status == "UNAVAILABLE":

            mode = "FEATURE_FALLBACK"

        elif user is None:

            mode = "COLD_START"

        elif preferences:

            mode = "BEHAVIOR_BASED"

        else:

            mode = "PROFILE_BASED"

        results = ranked[:final_limit]

        return {
            **retrieval,
            "personalization_mode": mode,
            "feature_status": feature_status,
            "rerank_candidate_count": len(rows),
            "result_count": len(results),
            "results": results
        }
