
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


def parse_price(fee_text, is_free):

    text = str(fee_text or "").strip()

    amounts = []

    for number, unit in PRICE_PATTERN.findall(text):

        amount = (
            Decimal(number.replace(",", ""))
            * MULTIPLIERS[unit]
        )

        if amount >= 0 and amount == amount.to_integral_value():
            amounts.append(int(amount))

    explicit_free = text in {
        "무료",
        "무료관람",
        "무료 관람",
        "입장 무료"
    }

    # 무료 여부와 요금 정보가 충돌
    if is_free is True and any(p > 0 for p in amounts):
        return None, None, "CONFLICT"

    if is_free is False and explicit_free:
        return None, None, "CONFLICT"

    # 무료 행사
    if is_free is True:
        if not text or explicit_free or amounts == [0]:
            return 0, 0, "FREE"

        return None, None, "UNPARSED"

    if explicit_free:
        return 0, 0, "FREE"

    # 요금 정보 없음
    if not text:
        return None, None, "UNKNOWN"

    # 가격 범위 및 복합 조건은 별도 검토
    ambiguous_tokens = [
        "~", "∼", "부터", "이상", "이하",
        "할인", "%", "선택제", "별도", "문의"
    ]

    if any(token in text for token in ambiguous_tokens):
        return None, None, "UNPARSED"

    # 추출 가능한 금액 존재
    if amounts:

        if is_free is False and max(amounts) == 0:
            return None, None, "CONFLICT"

        return min(amounts), max(amounts), "SUCCESS"

    # 파싱 불가능
    return None, None, "UNPARSED"


if __name__ == "__main__":

    samples = [
        ("전석 20,000원", False),
        ("전석 2만원", False),
        ("전석35,000원", False),
        ("R석 70,000원 / S석 60,000원", False),
        ("1.5만원", False),
        ("5천원", False),
        ("관람료 선택제", False),
        ("무료", True),
        (None, True),
        (None, None),
        ("20,000원", True),
        ("무료", False),
        ("1~3만원", False)
    ]

    for text, is_free in samples:

        result = parse_price(text, is_free)

        print(f"{str(text):30} -> {result}")
