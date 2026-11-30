import sys
import argparse

from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "src/rag")
)

import index_gold_events as base
import sync_gold_events as sync


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--expected-run-id",
        required=True
    )

    args = parser.parse_args()

    original_read = base.read_gold_events

    def verified_read():

        events = original_read()

        actual_runs = {
            row["gold_run_id"]
            for row in events
        }

        if actual_runs != {
            args.expected_run_id
        }:

            raise RuntimeError(
                "GOLD_RUN_ID_MISMATCH"
            )

        return events

    # 동기화 과정에서 발생하는 모든 Gold 조회에
    # 동일한 배치 버전 검증을 적용한다.

    with patch.object(
        base,
        "read_gold_events",
        verified_read
    ):

        counts = sync.sync_production()

    print("SYNC_COUNTS:", counts)

    print(
        "VERIFIED_GOLD_RUN_ID:",
        args.expected_run_id
    )

    print("[SUCCESS] Vector runner job")


if __name__ == "__main__":

    main()
