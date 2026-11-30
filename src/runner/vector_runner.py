import os
import re
import sys
import json
import time
import hmac
import signal
import threading
import subprocess

from pathlib import Path
from http.server import (
    BaseHTTPRequestHandler,
    ThreadingHTTPServer
)


ROOT = Path("/opt/cultureflow")

PORT = 8088

JOB_NAME = "sync_gold_events"

TIMEOUT_SECONDS = 600

MAX_BODY_BYTES = 16384

MAX_OUTPUT_CHARS = 12000

TOKEN_PATH = Path(
    "/run/secrets/runner_token"
)

TOKEN = TOKEN_PATH.read_text(
    encoding="utf-8"
).strip()

if len(TOKEN) < 16:

    raise RuntimeError(
        "INVALID_RUNNER_TOKEN"
    )

JOB_LOCK = threading.Lock()

RUN_ID_PATTERN = re.compile(
    r"[0-9]{8}T[0-9]{12}Z"
)


def valid_run_id(value):

    return (
        isinstance(value, str)
        and RUN_ID_PATTERN.fullmatch(value)
        is not None
    )


def validate_request(payload):

    if not isinstance(payload, dict):

        raise ValueError("INVALID_PAYLOAD")

    if set(payload) != {
        "job_name",
        "run_id",
        "pipeline_run_id"
    }:

        raise ValueError(
            "INVALID_REQUEST_FIELDS"
        )

    if payload["job_name"] != JOB_NAME:

        raise ValueError(
            "JOB_NOT_ALLOWED"
        )

    if not valid_run_id(
        payload["run_id"]
    ):

        raise ValueError(
            "INVALID_RUN_ID"
        )

    pipeline_id = payload["pipeline_run_id"]

    if (
        not isinstance(pipeline_id, str)
        or not pipeline_id.strip()
        or len(pipeline_id) > 250
        or any(
            ord(char) < 32
            for char in pipeline_id
        )
    ):

        raise ValueError(
            "INVALID_PIPELINE_RUN_ID"
        )

    return payload


def execute_job(payload):

    started = time.monotonic()

    command = [
        sys.executable,
        "-u",
        str(
            ROOT
            / "src/runner/vector_job.py"
        ),
        "--expected-run-id",
        payload["run_id"]
    ]

    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        start_new_session=True
    )

    timed_out = False

    try:

        output, _ = process.communicate(
            timeout=TIMEOUT_SECONDS
        )

    except subprocess.TimeoutExpired:

        timed_out = True

        try:

            os.killpg(
                process.pid,
                signal.SIGKILL
            )

        except ProcessLookupError:

            pass

        output, _ = process.communicate()

    success_marker = (
        "[SUCCESS] Vector runner job"
    )

    succeeded = (
        not timed_out
        and process.returncode == 0
        and success_marker in output.splitlines()
    )

    safe_output = output.replace(
        TOKEN,
        "[REDACTED]"
    )

    print(
        "JOB:", JOB_NAME,
        "| RUN_ID:", payload["run_id"],
        "| STATUS:",
        "SUCCESS" if succeeded else "FAILED",
        flush=True
    )

    return {
        "job_name": JOB_NAME,

        "run_id": payload["run_id"],

        "pipeline_run_id":
            payload["pipeline_run_id"],

        "status":
            "SUCCESS" if succeeded else "FAILED",

        "exit_code": process.returncode,

        "timed_out": timed_out,

        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),

        "stdout_tail":
            safe_output[-MAX_OUTPUT_CHARS:]
    }


class Handler(BaseHTTPRequestHandler):

    server_version = (
        "CultureFlowVectorRunner/1.0"
    )

    def setup(self):

        super().setup()

        self.connection.settimeout(15)

    def send_json(self, status, payload):

        body = json.dumps(
            payload,
            ensure_ascii=False
        ).encode("utf-8")

        self.send_response(status)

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

            pass

    def authorized(self):

        supplied = self.headers.get(
            "Authorization",
            ""
        )

        return hmac.compare_digest(
            supplied.encode("utf-8"),
            f"Bearer {TOKEN}".encode("utf-8")
        )

    def do_GET(self):

        if self.path != "/health":

            self.send_json(
                404,
                {"error": "NOT_FOUND"}
            )

            return

        self.send_json(
            200,
            {
                "status": "healthy",
                "service": "vector-runner",
                "version": "1.0",
                "busy": JOB_LOCK.locked(),
                "allowed_jobs": [JOB_NAME]
            }
        )

    def do_POST(self):

        if self.path != "/jobs/run":

            self.send_json(
                404,
                {"error": "NOT_FOUND"}
            )

            return

        if not self.authorized():

            self.send_json(
                401,
                {"error": "UNAUTHORIZED"}
            )

            return

        try:

            length = int(
                self.headers.get(
                    "Content-Length",
                    "0"
                )
            )

            if not (
                0 < length <= MAX_BODY_BYTES
            ):

                raise ValueError(
                    "INVALID_BODY_SIZE"
                )

            payload = json.loads(
                self.rfile.read(length)
            )

            validate_request(payload)

        except (
            ValueError,
            UnicodeError,
            TimeoutError
        ) as error:

            self.send_json(
                400,
                {
                    "error":
                        "INVALID_REQUEST",
                    "error_type":
                        type(error).__name__
                }
            )

            return

        if not JOB_LOCK.acquire(
            blocking=False
        ):

            self.send_json(
                409,
                {"error": "RUNNER_BUSY"}
            )

            return

        try:

            result = execute_job(payload)

            status = (
                200
                if result["status"] == "SUCCESS"
                else 500
            )

            self.send_json(status, result)

        except Exception as error:

            self.send_json(
                500,
                {
                    "status": "FAILED",
                    "error_type":
                        type(error).__name__
                }
            )

        finally:

            JOB_LOCK.release()


def main():

    server = ThreadingHTTPServer(
        ("0.0.0.0", PORT),
        Handler
    )

    print(
        "[SUCCESS] Vector Runner listening",
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":

    main()
