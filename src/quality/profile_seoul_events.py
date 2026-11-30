
import json
from pathlib import Path
from urllib.parse import urlparse, parse_qs

import pandas as pd


RAW_DIR = Path("data/raw/seoul")


def load_raw_data():

    run_dirs = sorted(
        path for path in RAW_DIR.iterdir()
        if path.is_dir()
    )

    if not run_dirs:
        raise RuntimeError("수집 데이터가 없습니다.")

    latest_run = run_dirs[-1]

    files = sorted(latest_run.glob("page_*.json"))

    rows = []
    expected_counts = set()

    for file in files:
        with file.open("r", encoding="utf-8") as f:
            data = json.load(f)

        payload = data["culturalEventInfo"]
        expected_counts.add(payload["list_total_count"])
        rows.extend(payload["row"])

    print(f"수집 경로: {latest_run}")
    print(f"파일 수: {len(files)}")
    print(f"원천 전체 건수: {expected_counts}")

    return pd.DataFrame(rows)


def extract_event_id(url):

    if pd.isna(url):
        return None

    query = urlparse(str(url)).query
    params = parse_qs(query)

    return params.get("cultcode", [None])[0]


def profile_data(df):

    print("\n===== 1. 데이터 기본 정보 =====")

    print(f"전체 행 수: {len(df):,}")
    print(f"전체 컬럼 수: {len(df.columns)}")

    print("\n===== 2. 결측치 분석 =====")

    df = df.replace(r"^\s*$", pd.NA, regex=True)

    null_report = pd.DataFrame({
        "null_count": df.isna().sum(),
        "null_rate": (
            df.isna().mean() * 100
        ).round(2)
    })

    print(
        null_report.sort_values(
            "null_rate",
            ascending=False
        )
    )

    print("\n===== 3. 전체 행 중복 =====")

    print(
        "중복 행 수:",
        df.duplicated().sum()
    )

    print("\n===== 4. 행사 ID 검증 =====")

    df["event_id"] = df["HMPG_ADDR"].apply(
        extract_event_id
    )

    valid_ids = df["event_id"].dropna()

    print("ID 누락:", df["event_id"].isna().sum())
    print("고유 ID:", valid_ids.nunique())
    print("ID 중복:", valid_ids.duplicated().sum())

    print("\n===== 5. 날짜 데이터 검증 =====")

    start_date = pd.to_datetime(
        df["STRTDATE"],
        errors="coerce"
    )

    end_date = pd.to_datetime(
        df["END_DATE"],
        errors="coerce"
    )

    print("시작일 누락 또는 오류:", start_date.isna().sum())
    print("종료일 누락 또는 오류:", end_date.isna().sum())

    print(
        "종료일이 시작일보다 빠른 건수:",
        (end_date < start_date).sum()
    )

    print("\n===== 6. 행사 카테고리 분포 =====")

    print(df["CODENAME"].value_counts(dropna=False))

    print("\n===== 7. 무료 / 유료 분포 =====")

    print(df["IS_FREE"].value_counts(dropna=False))

    print("\n===== 8. 자치구 분포 =====")

    print(df["GUNAME"].value_counts(dropna=False))

    print("\n===== 9. 요금 데이터 샘플 =====")

    print(df["USE_FEE"].dropna().head(20).to_string(index=False))


if __name__ == "__main__":

    df = load_raw_data()
    profile_data(df)
