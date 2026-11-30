import json

from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError
)


ReasonCode = Literal[
    "FILTER_MATCH",
    "SEMANTIC_MATCH",
    "USER_PREFERENCE_MATCH",
    "EVENT_ENGAGEMENT"
]


REASON_LABELS = {
    "FILTER_MATCH":
        "요청한 검색 조건을 충족합니다.",
    "SEMANTIC_MATCH":
        "질문과의 의미 유사도를 반영했습니다.",
    "USER_PREFERENCE_MATCH":
        "사용자 선호도를 반영했습니다.",
    "EVENT_ENGAGEMENT":
        "행사 참여도 지표를 반영했습니다."
}


class SelectedSource(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        strict=True
    )

    citation_id: str = Field(
        pattern=r"^S[1-5]$"
    )

    reason: ReasonCode


class RecommendationOutput(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        strict=True
    )

    selected: list[SelectedSource] = Field(
        min_length=1,
        max_length=5
    )


class ResponseValidationError(ValueError):
    pass


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:
            raise ResponseValidationError(
                "DUPLICATE_JSON_KEY"
            )

        result[key] = value

    return result


def reject_invalid_constant(value):

    raise ResponseValidationError(
        "INVALID_JSON_CONSTANT"
    )


class ResponseValidator:

    MAX_OUTPUT_LENGTH = 4000

    @staticmethod
    def schema():

        return (
            RecommendationOutput
            .model_json_schema()
        )

    @staticmethod
    def allowed_reasons(source):

        reasons = {
            "FILTER_MATCH"
        }

        supported = source.get(
            "recommendation_reasons",
            []
        )

        for reason in supported:

            if reason in REASON_LABELS:

                reasons.add(reason)

        # 의미 검색 점수가 존재하지 않으면
        # 의미 검색 근거를 사용할 수 없다.

        if source.get(
            "semantic_score"
        ) is None:

            reasons.discard(
                "SEMANTIC_MATCH"
            )

        return reasons

    def build_model_context(self, sources):

        output = []

        seen = set()

        for source in sources:

            citation_id = source[
                "citation_id"
            ]

            if citation_id in seen:

                raise ResponseValidationError(
                    "DUPLICATE_SOURCE_ID"
                )

            seen.add(citation_id)

            output.append({
                "citation_id":
                    citation_id,
                "allowed_reasons":
                    sorted(
                        self.allowed_reasons(
                            source
                        )
                    )
            })

        return output

    def parse_output(self, raw):

        if (
            not isinstance(raw, str)
            or not raw.strip()
        ):

            raise ResponseValidationError(
                "EMPTY_MODEL_OUTPUT"
            )

        if len(raw) > self.MAX_OUTPUT_LENGTH:

            raise ResponseValidationError(
                "MODEL_OUTPUT_TOO_LONG"
            )

        try:

            payload = json.loads(
                raw,
                object_pairs_hook=(
                    reject_duplicate_keys
                ),
                parse_constant=(
                    reject_invalid_constant
                )
            )

        except json.JSONDecodeError as error:

            raise ResponseValidationError(
                "INVALID_JSON"
            ) from error

        try:

            return (
                RecommendationOutput
                .model_validate(payload)
            )

        except ValidationError as error:

            raise ResponseValidationError(
                "SCHEMA_VALIDATION_FAILED"
            ) from error

    def validate(self, raw, sources):

        context = self.build_model_context(
            sources
        )

        source_map = {
            item["citation_id"]:
                set(item["allowed_reasons"])
            for item in context
        }

        if not source_map:

            raise ResponseValidationError(
                "EMPTY_SOURCE_CONTEXT"
            )

        output = self.parse_output(raw)

        seen = set()

        validated = []

        for item in output.selected:

            citation_id = item.citation_id

            reason = item.reason

            if citation_id not in source_map:

                raise ResponseValidationError(
                    "UNKNOWN_CITATION_ID"
                )

            if citation_id in seen:

                raise ResponseValidationError(
                    "DUPLICATE_CITATION_ID"
                )

            if reason not in source_map[
                citation_id
            ]:

                raise ResponseValidationError(
                    "UNSUPPORTED_RECOMMENDATION_REASON"
                )

            seen.add(citation_id)

            validated.append({
                "citation_id": citation_id,
                "reason": reason,
                "reason_text":
                    REASON_LABELS[reason]
            })

        # LLM이 행사 순위를 변경하거나
        # 추천 결과를 누락하지 못하도록 한다.

        expected_order = [
            source["citation_id"]
            for source in sources
        ]

        actual_order = [
            item["citation_id"]
            for item in validated
        ]

        if actual_order != expected_order:

            raise ResponseValidationError(
                "SOURCE_ORDER_OR_COVERAGE_MISMATCH"
            )

        return validated

    def render(self, validated):

        return "\n".join(
            f'[{item["citation_id"]}] '
            f'{item["reason_text"]}'
            for item in validated
        )

    def fallback(self, sources):

        return [
            {
                "citation_id":
                    source["citation_id"],
                "reason":
                    "FILTER_MATCH",
                "reason_text":
                    REASON_LABELS["FILTER_MATCH"]
            }
            for source in sources
        ]
