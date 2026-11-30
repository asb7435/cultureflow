import os
import re
import json
import stat
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]

REPORT = (
    ROOT
    / "docs/profiling/secret_exposure_report.json"
)

SENSITIVE_KEYS = {
    "SEOUL_API_KEY",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_SECRET",
    "AIRFLOW_JWT_SECRET",
    "CDC_MYSQL_ROOT_PASSWORD",
    "CDC_MYSQL_APP_PASSWORD",
    "CDC_MYSQL_DEBEZIUM_PASSWORD"
}

PROTECTED_PATHS = [
    ".env",
    "airflow/secrets/runner_token",
    "data/backups/catalog/"
]

MAX_FILE_BYTES = 20 * 1024 * 1024

PATTERNS = {
    "PRIVATE_KEY_HEADER": re.compile(
        rb"-----BEGIN (?:RSA |EC |OPENSSH )?"
        rb"PRIVATE KEY-----"
    ),
    "AWS_ACCESS_KEY_PATTERN": re.compile(
        rb"(?:AKIA|ASIA)[A-Z0-9]{16}"
    ),
    "GITHUB_TOKEN_PATTERN": re.compile(
        rb"gh[pousr]_[A-Za-z0-9]{30,}"
    ),
    "GITHUB_FINE_GRAINED_TOKEN": re.compile(
        rb"github_pat_[A-Za-z0-9_]{40,}"
    )
}


def git(*args):

    return subprocess.run(
        ["git", *args],
        cwd=ROOT,
        capture_output=True,
        timeout=120
    )


def is_ignored(path):

    result = git(
        "check-ignore", "-q", path
    )

    assert result.returncode in (0, 1)

    return result.returncode == 0


def tracked_files():

    result = git(
        "ls-files", "-z"
    )

    assert result.returncode == 0

    return {
        os.fsdecode(item)
        for item in result.stdout.split(b"\0")
        if item
    }


def candidate_files():

    result = git(
        "ls-files",
        "--cached",
        "--others",
        "--exclude-standard",
        "-z"
    )

    assert result.returncode == 0

    return sorted({
        os.fsdecode(item)
        for item in result.stdout.split(b"\0")
        if item
    })


def load_secrets():

    values = dotenv_values(
        ROOT / ".env",
        interpolate=False
    )

    secrets = {}

    for key in SENSITIVE_KEYS:

        value = values.get(key)

        assert value, (
            "MISSING_SECRET_KEY: " + key
        )

        secrets[key] = value.encode("utf-8")

    token_path = (
        ROOT / "airflow/secrets/runner_token"
    )

    assert token_path.is_file()

    token = token_path.read_bytes().strip()

    assert token

    secrets["RUNNER_TOKEN"] = token

    return secrets


def scan_content(content, secrets):

    findings = []

    for key, value in secrets.items():

        # Short values can match unrelated source text.
        # These are reported as coverage limitations.
        if len(value) < 8:
            continue

        if value in content:

            findings.append({
                "type": "ACTUAL_SECRET_MATCH",
                "key": key
            })

    for name, pattern in PATTERNS.items():

        if pattern.search(content):

            findings.append({
                "type": "TOKEN_PATTERN_MATCH",
                "key": name
            })

    return findings


def scan_file(path, relative, secrets):

    if path.is_symlink():

        return [], {
            "file": relative,
            "reason": "SYMLINK_REVIEW_REQUIRED"
        }

    if not path.is_file():

        return [], {
            "file": relative,
            "reason": "NOT_REGULAR_FILE"
        }

    if path.stat().st_size > MAX_FILE_BYTES:

        return [], {
            "file": relative,
            "reason": "FILE_SIZE_LIMIT"
        }

    content = path.read_bytes()

    findings = scan_content(
        content,
        secrets
    )

    return [
        {
            "file": relative,
            **item
        }
        for item in findings
    ], None


def inspect_recovery_images():

    result = subprocess.run(
        [
            "docker", "image", "ls",
            "cultureflow/catalog-rollback",
            "--format", "{{.Repository}}:{{.Tag}}"
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30
    )

    assert result.returncode == 0

    return [
        line.strip()
        for line in result.stdout.splitlines()
        if line.strip()
    ]


def main():

    print("===== SECRET EXPOSURE AUDIT =====")

    # TC01: Existing secret sources.

    secrets = load_secrets()

    print("[PASS] TC01 Secret sources loaded")
    print("SECRET_KEYS:", len(secrets))

    # TC02: Protected paths excluded from Git.

    for path in PROTECTED_PATHS:

        assert is_ignored(path), (
            "GIT_IGNORE_MISSING: " + path
        )

    print("[PASS] TC02 Protected paths ignored")

    # TC03: No protected files in Git index.

    tracked = tracked_files()

    protected_tracked = [
        name
        for name in tracked
        if (
            name == ".env"
            or name.startswith("airflow/secrets/")
            or name.startswith("data/backups/")
        )
    ]

    assert not protected_tracked, (
        "PROTECTED_FILES_TRACKED: "
        + ", ".join(protected_tracked)
    )

    print("[PASS] TC03 Protected Git index")

    # TC04: Environment file permissions.

    env_mode = stat.S_IMODE(
        (ROOT / ".env").stat().st_mode
    )

    print("ENV_MODE:", oct(env_mode))

    permission_warnings = []

    if env_mode & 0o077:

        permission_warnings.append(
            ".env"
        )

    token_path = (
        ROOT / "airflow/secrets/runner_token"
    )

    token_mode = stat.S_IMODE(
        token_path.stat().st_mode
    )

    print("RUNNER_TOKEN_MODE:", oct(token_mode))

    if token_mode & 0o007:

        permission_warnings.append(
            "airflow/secrets/runner_token"
        )

    print("[PASS] TC04 Permission inventory")

    # TC05: Scan engine positive control.

    synthetic = {
        "SYNTHETIC_SECRET":
            b"cultureflow-test-secret-123456789"
    }

    positive = scan_content(
        b"prefix cultureflow-test-secret-123456789 suffix",
        synthetic
    )

    assert any(
        row["key"] == "SYNTHETIC_SECRET"
        for row in positive
    )

    print("[PASS] TC05 Positive control")

    # TC06: Scan engine negative control.

    assert not scan_content(
        b"ordinary source code",
        synthetic
    )

    print("[PASS] TC06 Negative control")

    # TC07: Example configuration scan.

    example = (
        ROOT / ".env.example"
    ).read_bytes()

    assert not scan_content(
        example,
        secrets
    )

    print("[PASS] TC07 Environment example clean")

    # TC08: All potential Git commit files.

    files = candidate_files()

    assert files

    findings = []
    skipped = []

    for relative in files:

        result, skip = scan_file(
            ROOT / relative,
            relative,
            secrets
        )

        findings.extend(result)

        if skip:

            skipped.append(skip)

    print("GIT_CANDIDATE_FILES:", len(files))
    print("SCANNED_FILES:", len(files) - len(skipped))
    print("SECRET_FINDINGS:", len(findings))
    print("SKIPPED_FILES:", len(skipped))

    for item in findings:

        print(
            "[FINDING]",
            item["file"],
            "| TYPE:", item["type"],
            "| KEY:", item["key"]
        )

    for item in skipped:

        print(
            "[REVIEW]",
            item["file"],
            "| REASON:", item["reason"]
        )

    print("[PASS] TC08 Working tree scan completed")

    # TC09: Scan staged content separately.

    staged_findings = []
    staged_skipped = []

    for relative in sorted(tracked):

        result = git(
            "show",
            ":" + relative
        )

        if result.returncode != 0:

            staged_skipped.append(relative)

            continue

        if len(result.stdout) > MAX_FILE_BYTES:

            staged_skipped.append(relative)

            continue

        for item in scan_content(
            result.stdout,
            secrets
        ):

            staged_findings.append({
                "file": relative,
                **item
            })

    for item in staged_findings:

        print(
            "[STAGED_FINDING]",
            item["file"],
            "| KEY:", item["key"]
        )

    print("[PASS] TC09 Git index scan completed")

    # TC10: Recovery image inventory.

    recovery_images = inspect_recovery_images()

    for image in recovery_images:

        print(
            "LOCAL_ONLY_RECOVERY_IMAGE:",
            image
        )

    print("[PASS] TC10 Recovery image inventory")

    short_keys = sorted(
        key
        for key, value in secrets.items()
        if len(value) < 8
    )

    status = (
        "REVIEW_REQUIRED"
        if (
            findings
            or staged_findings
            or skipped
            or staged_skipped
            or short_keys
            or permission_warnings
        )
        else "PASS"
    )

    report = {
        "task": "TASK-051-02-A",
        "status": status,
        "audit_completed": True,
        "secret_sources": len(secrets),
        "candidate_files": len(files),
        "scanned_files": (
            len(files) - len(skipped)
        ),
        "findings": findings,
        "staged_findings": staged_findings,
        "skipped_files": skipped,
        "staged_skipped": staged_skipped,
        "short_secret_keys": short_keys,
        "permission_warnings": permission_warnings,
        "recovery_images_local_only": recovery_images,
        "source_files_modified": False,
        "credentials_changed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== SECRET EXPOSURE SUMMARY =====")
    print("AUDIT_STATUS:", status)
    print("SECRET_SOURCES:", len(secrets))
    print("GIT_CANDIDATE_FILES:", len(files))
    print("SCANNED_FILES:", report["scanned_files"])
    print("WORKTREE_FINDINGS:", len(findings))
    print("STAGED_FINDINGS:", len(staged_findings))
    print("SKIPPED_FILES:", len(skipped))
    print("STAGED_SKIPPED:", len(staged_skipped))
    print("SHORT_SECRET_KEYS:", short_keys)
    print("PERMISSION_WARNINGS:", permission_warnings)
    print("LOCAL_RECOVERY_IMAGES:", len(recovery_images))
    print("CREDENTIALS_CHANGED: False")
    print("REPORT:", REPORT)

    print("[SUCCESS] TASK-051-02-A AUDIT COMPLETED")


if __name__ == "__main__":

    main()
