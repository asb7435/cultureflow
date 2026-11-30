
from pathlib import Path

import pandas as pd

from profile_seoul_events import (
    load_raw_data,
    extract_event_id,
)


REPORT_DIR = Path("data/quality")
REPORT_DIR.mkdir(parents=True, exist_ok=True)


def analyze_anomalies(df):

    df = df.replace(r"^\s*$", pd.NA, regex=True)

    df["event_id"] = df["HMPG_ADDR"].apply(
        extract_event_id
    )

    df["start_date"] = pd.to_datetime(
        df["STRTDATE"],
        errors="coerce",
        format="mixed"
    )

    df["end_date"] = pd.to_datetime(
        df["END_DATE"],
        errors="coerce",
        format="mixed"
    )

    # 1. 날짜 역전 오류
    invalid_dates = df[
        df["end_date"] < df["start_date"]
    ].copy()

    columns = [
        "event_id",
        "TITLE",
        "DATE",
        "STRTDATE",
        "END_DATE",
        "RGSTDATE",
        "HMPG_ADDR",
    ]

    print("\n===== 날짜 오류 상세 =====")
    print("오류 건수:", len(invalid_dates))

    print(
        invalid_dates[columns]
        .head(10)
        .to_string(index=False)
    )

    invalid_dates[columns].to_csv(
        REPORT_DIR / "invalid_dates.csv",
        index=False,
        encoding="utf-8-sig"
    )

    # 2. 무료·유료별 요금 정보 누락
    print("\n===== 요금 결측치 분석 =====")

    fee_report = (
        df.groupby("IS_FREE", dropna=False)
        ["USE_FEE"]
        .agg(
            total="size",
            non_null="count"
        )
    )

    fee_report["null_count"] = (
        fee_report["total"]
        - fee_report["non_null"]
    )

    print(fee_report)

    # 3. 유료 행사 중 요금 미확인
    paid_missing_fee = df[
        (df["IS_FREE"] == "유료")
        & df["USE_FEE"].isna()
    ]

    print(
        "\n유료 행사 중 요금 누락:",
        len(paid_missing_fee)
    )

    # 4. 현재 및 향후 행사 수
    today = (
        pd.Timestamp.now(tz="Asia/Seoul")
        .normalize()
        .tz_localize(None)
    )

    valid = df[
        df["start_date"].notna()
        & df["end_date"].notna()
        & (df["end_date"] >= df["start_date"])
    ]

    print("\n===== 행사 기간별 분포 =====")
    print("기준일:", today.date())

    print(
        "종료 행사:",
        (valid["end_date"] < today).sum()
    )

    print(
        "진행 중 행사:",
        (
            (valid["start_date"] <= today)
            & (valid["end_date"] >= today)
        ).sum()
    )

    print(
        "예정 행사:",
        (valid["start_date"] > today).sum()
    )


if __name__ == "__main__":
    df = load_raw_data()
    analyze_anomalies(df)
