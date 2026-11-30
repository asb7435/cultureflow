import os
import sys
import json
import stat
import hashlib
import tempfile
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

from dotenv import dotenv_values
from cryptography.fernet import Fernet


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/setup")
)

from generate_secret_template import (
    SECRET_KEYS,
    generate_environment
)

ENV = ROOT / ".env"
EXAMPLE = ROOT / ".env.example"

REPORT_PATH = (
    ROOT
    / "docs/profiling/environment_configuration_report.json"
)

REQUIRED_KEYS = {
    "SEOUL_API_BASE_URL",
    "SEOUL_API_KEY",
    "MINIO_ENDPOINT",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "AIRFLOW_UID",
    "AIRFLOW_DB_NAME",
    "AIRFLOW_DB_USER",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_SECRET",
    "AIRFLOW_JWT_SECRET",
    "CDC_MYSQL_ROOT_PASSWORD",
    "CDC_MYSQL_APP_PASSWORD",
    "CDC_MYSQL_DEBEZIUM_PASSWORD"
}

OPTIONAL_KEYS = {
    "CULTUREFLOW_TRINO_HOST",
    "CULTUREFLOW_TRINO_PORT",
    "CULTUREFLOW_QDRANT_URL",
    "CULTUREFLOW_OLLAMA_URL",
    "CULTURELINK_MYSQL_HOST",
    "CULTURELINK_MYSQL_PORT",
    "CULTURELINK_ACTIVITY_TRACKING"
}


def checksum(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def load_environment(path):

    return dict(
        dotenv_values(
            path,
            interpolate=False
        )
    )


def validate_generated(path):

    values = load_environment(path)

    assert all(
        values.get(key)
        for key in SECRET_KEYS
    )

    assert len({
        values[key]
        for key in SECRET_KEYS
    }) == len(SECRET_KEYS)

    for key in SECRET_KEYS - {
        "MINIO_ROOT_USER",
        "AIRFLOW_FERNET_KEY"
    }:

        value = values[key]

        assert len(value) == 48

        bytes.fromhex(value)

    Fernet(
        values["AIRFLOW_FERNET_KEY"].encode(
            "ascii"
        )
    )

    assert not values["SEOUL_API_KEY"]

    assert stat.S_IMODE(
        path.stat().st_mode
    ) == 0o600

    return values


def main():

    print("===== ENVIRONMENT CONFIGURATION =====")

    assert ENV.is_file()

    original_checksum = checksum(ENV)

    actual = load_environment(ENV)

    example = load_environment(EXAMPLE)

    # TC01: Existing environment available.

    assert REQUIRED_KEYS <= set(actual)

    print("[PASS] TC01 Existing environment available")

    # TC02: All required template keys.

    assert REQUIRED_KEYS <= set(example)

    print("[PASS] TC02 Required example keys")

    # TC03: All existing keys documented.

    missing = set(actual) - set(example)

    assert not missing, (
        "Missing example keys: "
        + ", ".join(sorted(missing))
    )

    print("[PASS] TC03 Existing key coverage")

    # TC04: Optional runtime settings.

    assert OPTIONAL_KEYS <= set(example)

    print("[PASS] TC04 Optional runtime settings")

    # TC05: No real secrets in example.

    sensitive = SECRET_KEYS | {
        "SEOUL_API_KEY"
    }

    for key in sensitive:

        assert not example.get(key), key

    example_text = EXAMPLE.read_text(
        encoding="utf-8"
    )

    for key in sensitive:

        value = actual.get(key)

        if value and len(value) >= 8:

            assert value not in example_text, (
                f"SECRET_IN_TEMPLATE: {key}"
            )

    print("[PASS] TC05 No actual secrets in template")

    # TC06: Existing required configuration.

    empty = sorted(
        key
        for key in REQUIRED_KEYS
        if not actual.get(key)
    )

    assert not empty, (
        "Missing runtime values: "
        + ", ".join(empty)
    )

    print("[PASS] TC06 Existing configuration complete")

    # TC07: Generate independent credentials.

    with tempfile.TemporaryDirectory() as directory:

        first = Path(directory) / "first.env"

        second = Path(directory) / "second.env"

        generate_environment(first)

        first_values = validate_generated(first)

        print("[PASS] TC07 New secret generation")

        # TC08: Independent installations.

        generate_environment(second)

        second_values = validate_generated(second)

        assert all(
            first_values[key] != second_values[key]
            for key in SECRET_KEYS
        )

        print("[PASS] TC08 Independent credentials")

        # TC09: Existing file overwrite protection.

        original = checksum(first)

        try:

            generate_environment(first)

        except FileExistsError:

            pass

        else:

            raise AssertionError(
                "OVERWRITE_NOT_BLOCKED"
            )

        assert checksum(first) == original

        print("[PASS] TC09 Overwrite protection")

    # TC10: Existing .env unchanged.

    assert checksum(ENV) == original_checksum

    print("[PASS] TC10 Original environment preserved")

    # TC11: Git exclusion.

    ignored = subprocess.run(
        ["git", "check-ignore", "-q", ".env"],
        cwd=ROOT
    )

    assert ignored.returncode == 0

    tracked = subprocess.run(
        [
            "git", "ls-files",
            "--error-unmatch",
            ".env"
        ],
        cwd=ROOT,
        capture_output=True
    )

    assert tracked.returncode != 0

    example_ignored = subprocess.run(
        [
            "git", "check-ignore",
            "-q", ".env.example"
        ],
        cwd=ROOT
    )

    assert example_ignored.returncode == 1

    print("[PASS] TC11 Git exclusion policy")

    # TC12: Current Compose configuration.

    result = subprocess.run(
        [
            str(
                ROOT
                / "scripts/cultureflow.sh"
            ),
            "validate"
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120
    )

    assert result.returncode == 0

    print("[PASS] TC12 Combined Compose validation")

    report = {
        "task": "TASK-051-01",
        "status": "PASS",
        "test_cases": 12,
        "passed": 12,
        "failed": 0,
        "actual_environment_keys": len(actual),
        "example_environment_keys": len(example),
        "required_keys": len(REQUIRED_KEYS),
        "optional_keys": len(OPTIONAL_KEYS),
        "missing_example_keys": sorted(missing),
        "generated_secret_keys": len(SECRET_KEYS),
        "existing_environment_preserved": True,
        "secret_generation_verified": True,
        "overwrite_protection_verified": True,
        "git_exclusion_verified": True,
        "compose_validation_verified": True,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT_PATH.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== ENVIRONMENT SUMMARY =====")
    print("TEST_CASES: 12")
    print("PASSED: 12")
    print("FAILED: 0")
    print("EXISTING_ENV_KEYS:", len(actual))
    print("EXAMPLE_ENV_KEYS:", len(example))
    print("REQUIRED_KEYS:", len(REQUIRED_KEYS))
    print("OPTIONAL_KEYS:", len(OPTIONAL_KEYS))
    print("MISSING_EXAMPLE_KEYS:", len(missing))
    print("GENERATED_SECRET_KEYS:", len(SECRET_KEYS))
    print("SECRET_EXPOSURE_IN_TEMPLATE: 0")
    print("ORIGINAL_ENV_CHANGED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT_PATH)
    print("[SUCCESS] TASK-051-01")


if __name__ == "__main__":
    main()
