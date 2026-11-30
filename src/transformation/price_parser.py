
import re
from decimal import Decimal


PRICE_PATTERN = re.compile(
    r"(\d[\d,]*(?:\.\d+)?)\s*(만원|천원|원)"
)

MULTIPLIERS = {
    "원": 1,
    "천원": 1000,
    "만원": 10000
}

FREE_EXPRESSIONS = {
    "무료",
    "무료관람",
    "입장무료",
    "전석무료",
    "무료입장",
    "무료체험",
    "전석무료(사전예약)"
}


def extract_amounts(text):

    amounts = []

    for number, unit in PRICE_PATTERN.findall(text):

        amount = (
            Decimal(number.replace(",", ""))
            * MULTIPLIERS[unit]
        )

        if amount >= 0 and amount == amount.to_integral_value():
            amounts.append(int(amount))

    return amounts


def parse_price(fee_text, is_free):

    text = str(fee_text or "").strip()

    compact = re.sub(r"\s+", "", text)

    amounts = extract_amounts(text)

    # 1. 요금 정보 누락
    if not text:
        if is_free is True:
            return 0, 0, "FREE"

        return None, None, "UNKNOWN"

    # 2. 무료·유료 혼합
    if "무료" in text and "유료" in text:
        return None, None, "MIXED"

    # 3. 별도 비용
    if "별도" in text:
        return None, None, "ADDITIONAL_FEE"

    # 4. 할인 및 대상별 조건
    conditional_tokens = [
        "할인", "%",
        "성인", "청소년", "어린이", "유아",
        "구민", "회원", "학생", "경로"
    ]

    if any(token in text for token in conditional_tokens):

        return None, None, "CONDITIONAL"

    # 5. 초대 행사
    if compact in {"전석초대", "초대"}:
        return None, None, "INVITATION"

    # 6. 가격이 유동적인 행사
    if any(token in text for token in [
        "상이", "선택제", "프로그램마다"
    ]):
        return None, None, "VARIABLE"

    # 7. 외부 정보 확인 필요
    if any(token in text for token in [
        "참고", "참조", "문의", "홈페이지"
    ]):
        return None, None, "REFERENCE"

    # 8. 명시적인 무료 표현
    if compact in FREE_EXPRESSIONS or compact in {
        "0", "0원"
    }:

        if is_free is False:
            return None, None, "CONFLICT"

        return 0, 0, "FREE"

    # 9. '없음'은 무료 플래그가 있을 때만 인정
    if compact == "없음":

        if is_free is True:
            return 0, 0, "FREE"

        return None, None, "UNKNOWN"

    # 10. 범위형 가격 및 복합 단위 보류
    if any(token in text for token in [
        "~", "∼", "부터", "이상", "이하"
    ]):
        return None, None, "UNPARSED"

    if re.search(r"\d+\s*만\s*\d+", text):
        return None, None, "UNPARSED"

    if re.search(r"\d+\s*천\s*\d+", text):
        return None, None, "UNPARSED"

    # 11. 원화 단위가 생략된 단일 가격
    if not amounts:

        match = re.fullmatch(
            r"(?:전석|일반석)?\s*"
            r"(\d{1,3}(?:,\d{3})+)",
            text
        )

        if match:
            amounts = [
                int(match.group(1).replace(",", ""))
            ]

    # 12. 무료 여부와 가격 충돌
    if is_free is True and any(
        price > 0 for price in amounts
    ):
        return None, None, "CONFLICT"

    # 13. 일반 가격
    if amounts:

        if is_free is False and max(amounts) == 0:
            return None, None, "CONFLICT"

        if is_free is True:
            return 0, 0, "FREE"

        return min(amounts), max(amounts), "SUCCESS"

    return None, None, "UNPARSED"


if __name__ == "__main__":

    samples = [
        ("전석 무료", True),
        ("전석무료", True),
        ("전석 초대", True),
        ("없음", True),
        ("없음", None),
        ("전석 30,000", False),
        ("무료(입장료 4,000원 별도)", True),
        ("무료(일부 프로그램 유료)", True),
        ("프로그램별 상이", False),
        ("전석 20,000원 (학생 50% 할인)", False),
        ("홈페이지 참고", None),
        ("30,000원", True),
        ("R석 70,000원 / S석 60,000원", False),
        ("1만 5천원", False)
    ]

    for text, is_free in samples:
        print(
            f"{str(text):40} -> "
            f"{parse_price(text, is_free)}"
        )
