
import os
import requests

from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("SEOUL_API_KEY")
BASE_URL = os.getenv("SEOUL_API_BASE_URL")
SERVICE_NAME = "culturalEventInfo"


def fetch_events(start: int, end: int) -> dict:

    url = (
        f"{BASE_URL}/{API_KEY}/json/"
        f"{SERVICE_NAME}/{start}/{end}"
    )

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    data = response.json()

    result = data.get(
        SERVICE_NAME, data
    ).get("RESULT", {})

    if result.get("CODE") != "INFO-000":
        raise RuntimeError(
            f"API error: {result}"
        )

    return data[SERVICE_NAME]


if __name__ == "__main__":

    data = fetch_events(1, 5)

    print("전체 데이터:", data["list_total_count"])
    print("수신 데이터:", len(data["row"]))

    for row in data["row"]:
        print(row["TITLE"])
