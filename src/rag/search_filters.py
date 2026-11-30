from dataclasses import dataclass
from datetime import date
from typing import Optional


@dataclass(frozen=True)
class SearchFilters:

    district: Optional[str] = None

    category: Optional[str] = None

    price_type: Optional[str] = None

    max_budget: Optional[int] = None

    start_date: Optional[date] = None

    end_date: Optional[date] = None

    limit: int = 100

    def __post_init__(self):

        for field in ("district", "category"):

            value = getattr(self, field)

            if value is not None:

                if not isinstance(value, str):
                    raise ValueError(field)

                if not value.strip():
                    raise ValueError(field)

                object.__setattr__(
                    self,
                    field,
                    value.strip()
                )

        if self.price_type not in {
            None,
            "FREE",
            "PAID",
            "CHECK_REQUIRED"
        }:
            raise ValueError("INVALID_PRICE_TYPE")

        if self.max_budget is not None:

            if type(self.max_budget) is not int:

                raise ValueError(
                    "INVALID_BUDGET_TYPE"
                )

            if self.max_budget < 0:

                raise ValueError(
                    "NEGATIVE_BUDGET"
                )

        if self.start_date is not None:

            if type(self.start_date) is not date:
                raise ValueError("INVALID_START_DATE")

        if self.end_date is not None:

            if type(self.end_date) is not date:
                raise ValueError("INVALID_END_DATE")

        if (
            self.start_date is not None
            and self.end_date is not None
            and self.start_date > self.end_date
        ):

            raise ValueError(
                "INVALID_DATE_RANGE"
            )

        if (
            type(self.limit) is not int
            or not 1 <= self.limit <= 1000
        ):

            raise ValueError("INVALID_LIMIT")
