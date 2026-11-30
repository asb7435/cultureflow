import hmac
import json
import os
import re
import signal
import subprocess
import threading
import time

from datetime import datetime, timezone, timedelta
from pathlib import Path
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer


# ==========================================
# 1. Runner 환경 설정
# ==========================================

HOST = "0.0.0.0"
PORT = 8088

BASE = "/opt/cultureflow/src/transformation"
COMMON = "/opt/cultureflow/src/common"
QUALITY = "/opt/cultureflow/src/quality"

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

SPARK_CONFIG = (
    "/opt/cultureflow/config/spark-defaults.conf"
)

TOKEN = Path(
    "/run/secrets/runner_token"
).read_text().strip()

if not TOKEN:
    raise RuntimeError("Runner 인증 토큰 누락")

KST = timezone(timedelta(hours=9))

JOB_TIMEOUT = 600

JOB_LOCK = threading.Lock()


# ==========================================
# 2. 공통 의존성 및 허용 작업
# ==========================================

COMMON_DEPENDENCIES = [
    f"{BASE}/bronze_manifest.py",
    f"{COMMON}/etl_history.py"
]

ALLOWED_JOBS = {

    "bronze_to_silver": {
        "script": f"{BASE}/bronze_to_silver.py",

        "dependencies": (
            COMMON_DEPENDENCIES + [
                f"{BASE}/standardize_seoul.py",
                f"{BASE}/price_parser.py",
                f"{BASE}/parse_event_prices.py",
                f"{QUALITY}/event_quality_rules.py",
                f"{BASE}/quarantine_events.py"
            ]
        ),

        "requires_as_of_date": False
    },

    "silver_to_gold": {
        "script": f"{BASE}/silver_to_gold.py",

        "dependencies": COMMON_DEPENDENCIES,

        "requires_as_of_date": True
    },

    "build_gold_statistics": {
        "script": f"{BASE}/build_gold_statistics.py",

        "dependencies": COMMON_DEPENDENCIES,

        "requires_as_of_date": True
    }
}


# ==========================================
# 3. 배치 기준일 생성
# ==========================================

def get_as_of_date(run_id):

    timestamp = datetime.strptime(
        run_id,
        "%Y%m%dT%H%M%S%fZ"
    )

    timestamp = timestamp.replace(
        tzinfo=timezone.utc
    )

    return timestamp.astimezone(
        KST
    ).date().isoformat()


# ==========================================
# 4. 요청 검증
# ==========================================

def validate_request(payload):

    if not isinstance(payload, dict):
        raise ValueError("JSON 객체가 필요합니다.")

    expected_fields = {
        "job_name",
        "run_id",
        "pipeline_run_id"
    }

    if set(payload) != expected_fields:
        raise ValueError("요청 필드 불일치")

    job_name = payload["job_name"]
    run_id = payload["run_id"]
    pipeline_run_id = payload["pipeline_run_id"]

    if not all(
        isinstance(value, str)
        for value in [
            job_name,
            run_id,
            pipeline_run_id
        ]
    ):
        raise ValueError("문자열 파라미터가 필요합니다.")

    if job_name not in ALLOWED_JOBS:
        raise ValueError("허용되지 않은 작업")

    if not re.fullmatch(
        r"[0-9]{8}T[0-9]{12}Z",
        run_id
    ):
        raise ValueError("잘못된 run_id 형식")

    get_as_of_date(run_id)

    if not re.fullmatch(
        r"[A-Za-z0-9_.:+-]{1,250}",
        pipeline_run_id
    ):
        raise ValueError(
            "잘못된 pipeline_run_id 형식"
        )

    return job_name, run_id, pipeline_run_id


# ==========================================
# 5. Spark 실행 명령어 구성
# ==========================================

def build_command(
    job_name,
    run_id,
    pipeline_run_id
):

    job = ALLOWED_JOBS[job_name]

    command = [
        SPARK_SUBMIT,

        "--properties-file",
        SPARK_CONFIG,

        "--py-files",
        ",".join(job["dependencies"]),

        job["script"],

        "--run-id",
        run_id,

        "--pipeline-run-id",
        pipeline_run_id
    ]

    if job["requires_as_of_date"]:

        command.extend([
            "--as-of-date",
            get_as_of_date(run_id)
        ])

    return command


# ==========================================
# 6. 프로세스 종료
# ==========================================

def stop_process(process):

    try:

        os.killpg(
            process.pid,
            signal.SIGTERM
        )

    except ProcessLookupError:

        pass

    try:

        process.wait(timeout=10)

    except subprocess.TimeoutExpired:

        try:

            os.killpg(
                process.pid,
                signal.SIGKILL
            )

        except ProcessLookupError:

            pass

        process.wait()


# ==========================================
# 7. Spark 작업 실행
# ==========================================

def execute_job(
    job_name,
    run_id,
    pipeline_run_id
):

    command = build_command(
        job_name,
        run_id,
        pipeline_run_id
    )

    started = time.monotonic()

    print(
        f"[START] job={job_name} "
        f"run_id={run_id}",
        flush=True
    )

    process = subprocess.Popen(
        command,
        shell=False,
        start_new_session=True
    )

    timed_out = False

    try:

        return_code = process.wait(
            timeout=JOB_TIMEOUT
        )

    except subprocess.TimeoutExpired:

        timed_out = True

        stop_process(process)

        return_code = process.returncode

    duration = round(
        time.monotonic() - started,
        3
    )

    if timed_out:

        status = "TIMEOUT"

    elif return_code == 0:

        status = "SUCCESS"

    else:

        status = "FAILED"

    result = {
        "job_name": job_name,
        "run_id": run_id,
        "pipeline_run_id": pipeline_run_id,
        "as_of_date": get_as_of_date(run_id),
        "status": status,
        "exit_code": return_code,
        "duration_seconds": duration
    }

    print(
        "[END]",
        json.dumps(result),
        flush=True
    )

    return result


# ==========================================
# 8. HTTP 요청 처리
# ==========================================

class RunnerHandler(BaseHTTPRequestHandler):

    def send_json(
        self,
        status_code,
        payload
    ):

        body = json.dumps(
            payload,
            ensure_ascii=False
        ).encode("utf-8")

        self.send_response(status_code)

        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )

        self.send_header(
            "Content-Length",
            str(len(body))
        )

        self.end_headers()

        try:

            self.wfile.write(body)

        except (
            BrokenPipeError,
            ConnectionResetError
        ):

            print(
                "[WARNING] Client disconnected",
                flush=True
            )


    def do_GET(self):

        if self.path == "/health":

            self.send_json(200, {
                "status": "healthy",
                "service": "spark-runner",
                "version": "2.0",
                "busy": JOB_LOCK.locked()
            })

        else:

            self.send_json(404, {
                "error": "Not Found"
            })


    def do_POST(self):

        if self.path != "/jobs/run":

            self.send_json(404, {
                "error": "Not Found"
            })

            return

        authorization = self.headers.get(
            "Authorization",
            ""
        )

        authenticated = hmac.compare_digest(
            authorization.encode("utf-8"),
            f"Bearer {TOKEN}".encode("utf-8")
        )

        if not authenticated:

            self.send_json(401, {
                "error": "Unauthorized"
            })

            return

        try:

            length = int(
                self.headers.get(
                    "Content-Length",
                    "0"
                )
            )

            if not 0 < length <= 4096:

                raise ValueError(
                    "요청 크기 제한 초과"
                )

            self.connection.settimeout(10)

            body = self.rfile.read(length)

            payload = json.loads(body)

            job_name, run_id, pipeline_run_id = (
                validate_request(payload)
            )

        except Exception:

            self.send_json(400, {
                "error": "Invalid request"
            })

            return

        if not JOB_LOCK.acquire(blocking=False):

            self.send_json(409, {
                "error": "Runner is busy"
            })

            return

        try:

            result = execute_job(
                job_name,
                run_id,
                pipeline_run_id
            )

            if result["status"] == "SUCCESS":

                code = 200

            elif result["status"] == "TIMEOUT":

                code = 504

            else:

                code = 500

        except Exception as error:

            print(
                "[ERROR]",
                type(error).__name__,
                flush=True
            )

            code = 500

            result = {
                "status": "FAILED",
                "error_type": type(error).__name__
            }

        finally:

            JOB_LOCK.release()

        self.send_json(code, result)


# ==========================================
# 9. Runner 시작
# ==========================================

def main():

    server = ThreadingHTTPServer(
        (HOST, PORT),
        RunnerHandler
    )

    print(
        f"[READY] Spark Runner V2 port={PORT}",
        flush=True
    )

    print(
        "[ALLOWED_JOBS]",
        list(ALLOWED_JOBS.keys()),
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":

    main()
