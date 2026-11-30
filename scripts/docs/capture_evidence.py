"""Record command output and metadata under the ignored profiling directory."""

import argparse
import json
import re
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task_id")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", args.task_id):
        parser.error("작업 ID에는 영문자, 숫자, 하이픈, 밑줄을 사용하세요.")
    if not args.command:
        parser.error("기록할 명령을 입력하세요.")

    root = Path(__file__).resolve().parents[2]
    runs = root / "docs" / "profiling" / "development"
    runs.mkdir(parents=True, exist_ok=True)
    evidence = Path(tempfile.mkdtemp(prefix=f"{args.task_id}-", dir=runs))
    started_at = utc_now()
    started = time.monotonic()
    with (evidence / "output.log").open("w", encoding="utf-8") as output:
        try:
            result = subprocess.run(
                args.command, cwd=root, stdout=output, stderr=subprocess.STDOUT
            )
            exit_code = result.returncode
        except OSError as error:
            output.write(f"{error}\n")
            exit_code = 127
        except KeyboardInterrupt:
            exit_code = 130

    report = {
        "task_id": args.task_id,
        "started_at": started_at,
        "finished_at": utc_now(),
        "duration_seconds": round(time.monotonic() - started, 6),
        "exit_code": exit_code,
        "status": "PASS" if exit_code == 0 else "FAIL",
        "output": "output.log",
    }
    (evidence / "report.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    print(evidence.relative_to(root))
    return exit_code if exit_code >= 0 else 128 - exit_code


if __name__ == "__main__":
    raise SystemExit(main())
