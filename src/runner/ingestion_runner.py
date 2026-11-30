import hmac
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

from datetime import datetime
from pathlib import Path
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from urllib.parse import quote, quote_plus


# ==========================================
# 1. Runner 기본 설정
# ==========================================

HOST = "0.0.0.0"
PORT = 8088

PROJECT_ROOT = "/opt/cultureflow"

TOKEN = Path(
    "/run/secrets/runner_token"
).read_text().strip()

if not TOKEN:
    raise RuntimeError("Runner 인증 토큰 누락")

JOB_TIMEOUT = 600

JOB_LOCK = threading.Lock()


# ==========================================
# 2. 허용된 실행 작업
# ==========================================

ALLOWED_JOBS = {
    "collect_seoul_events": {
        "module": "src.ingestion.collect_seoul_events"
    },
    "upload_bronze": {
        "module": "src.ingestion.upload_bronze"
    }
}


# ==========================================
# 3. 민감 정보 마스킹
# ==========================================

def mask_secrets(text):

    secret_names = [
        "SEOUL_API_KEY",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY"
    ]

    secrets = [TOKEN]

    for name in secret_names:

        value = os.environ.get(name)

        if value:
            secrets.append(value)

    for secret in secrets:

        for variant in {
            secret,
            quote(secret, safe=""),
            quote_plus(secret)
        }:

            text = text.replace(
                variant,
                "[REDACTED]"
            )

    return text


# ==========================================
# 4. 요청 파라미터 검증
# ==========================================

def validate_request(payload):

    if not isinstance(payload, dict):

        raise ValueError(
            "JSON 객체가 필요합니다."
        )

    expected_fields = {
        "job_name",
        "run_id",
        "pipeline_run_id"
    }

    if set(payload) != expected_fields:

        raise ValueError(
            "요청 필드 불일치"
        )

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

        raise ValueError(
            "문자열 파라미터가 필요합니다."
        )

    if job_name not in ALLOWED_JOBS:

        raise ValueError(
            "허용되지 않은 작업"
        )

    if not re.fullmatch(
        r"\d{8}T\d{12}Z",
        run_id
    ):

        raise ValueError(
            "잘못된 run_id 형식"
        )

    datetime.strptime(
        run_id,
        "%Y%m%dT%H%M%S%fZ"
    )

    if not re.fullmatch(
        r"[A-Za-z0-9_.:+-]{1,250}",
        pipeline_run_id
    ):

        raise ValueError(
            "잘못된 pipeline_run_id 형식"
        )

    return job_name, run_id, pipeline_run_id


# ==========================================
# 5. Python 실행 명령어 구성
# ==========================================

def build_command(job_name, run_id):

    job = ALLOWED_JOBS[job_name]

    return [
        sys.executable,
        "-u",
        "-m",
        job["module"],
        "--run-id",
        run_id
    ]


# ==========================================
# 6. 타임아웃 발생 시 프로세스 종료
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

        return process.communicate(
            timeout=10
        )

    except subprocess.TimeoutExpired:

        try:

            os.killpg(
                process.pid,
                signal.SIGKILL
            )

        except ProcessLookupError:

            pass

        return process.communicate()


# ==========================================
# 7. 수집 및 업로드 작업 실행
# ==========================================

def execute_job(
    job_name,
    run_id,
    pipeline_run_id
):

    command = build_command(
        job_name,
        run_id
    )

    started = time.monotonic()

    print(
        f"[START] job={job_name} "
        f"run_id={run_id}",
        flush=True
    )

    process = subprocess.Popen(
        command,
        cwd=PROJECT_ROOT,
        shell=False,
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace"
    )

    timed_out = False

    try:

        output, _ = process.communicate(
            timeout=JOB_TIMEOUT
        )

    except subprocess.TimeoutExpired:

        timed_out = True

        output, _ = stop_process(
            process
        )

    if output:

        print(
            mask_secrets(output),
            flush=True
        )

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

    def send_json(self, status_code, payload):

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

        self.wfile.write(body)


    def do_GET(self):

        if self.path == "/health":

            self.send_json(200, {
                "status": "healthy",
                "service": "ingestion-runner",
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

        # 요청 검증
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

            payload = json.loads(
                self.rfile.read(length)
            )

            job_name, run_id, pipeline_run_id = (
                validate_request(payload)
            )

        except Exception:

            self.send_json(400, {
                "error": "Invalid request"
            })

            return

        # 동시 실행 차단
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
                mask_secrets(str(error)),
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
        f"[READY] Ingestion Runner port={PORT}",
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":

    main()
