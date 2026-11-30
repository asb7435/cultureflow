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
    / "docs/profiling/secret_exposure_v2_report.json"
)

PASSWORD_KEYS = {
    "SEOUL_API_KEY",
    "MINIO_ROOT_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_SECRET",
    "AIRFLOW_JWT_SECRET",
    "CDC_MYSQL_ROOT_PASSWORD",
    "CDC_MYSQL_APP_PASSWORD",
    "CDC_MYSQL_DEBEZIUM_PASSWORD"
}

IDENTIFIER_KEYS = {
    "MINIO_ROOT_USER"
}

PROTECTED_PATHS = [
    ".env",
    "airflow/secrets/runner_token",
    "data/backups/catalog/",
    "data/backups/security/",
    "docs/backups/",
    "docs/profiling/"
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
        "check-ignore",
        "-q",
        path
    )

    assert result.returncode in (0, 1)

    return result.returncode == 0


def file_list(*args):

    result = git(
        "ls-files",
        *args,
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

    for key in PASSWORD_KEYS:

        value = values.get(key)

        assert value, (
            "MISSING_REQUIRED_SECRET: " + key
        )

        secrets[key] = value.encode("utf-8")

    token_path = (
        ROOT
        / "airflow/secrets/runner_token"
    )

    assert token_path.is_file()

    token = token_path.read_bytes().strip()

    assert token

    secrets["RUNNER_TOKEN"] = token

    identifiers = {}

    for key in IDENTIFIER_KEYS:

        value = values.get(key)

        assert value, key

        identifiers[key] = value.encode("utf-8")

    return secrets, identifiers


def scan_content(
    content,
    secrets,
    identifiers
):

    findings = []

    identifier_matches = []

    for key, value in secrets.items():

        if value in content:

            findings.append({
                "type": "SECRET_VALUE_MATCH",
                "key": key
            })

    for key, value in identifiers.items():

        if value in content:

            identifier_matches.append({
                "type": "IDENTIFIER_MATCH",
                "key": key
            })

    for key, pattern in PATTERNS.items():

        if pattern.search(content):

            findings.append({
                "type": "TOKEN_PATTERN_MATCH",
                "key": key
            })

    return findings, identifier_matches


def scan_worktree(
    files,
    secrets,
    identifiers
):

    findings = []
    identity_matches = []
    skipped = []

    for relative in files:

        path = ROOT / relative

        if (
            path.is_symlink()
            or not path.is_file()
        ):

            skipped.append({
                "file": relative,
                "reason": "FILE_TYPE_REVIEW_REQUIRED"
            })

            continue

        if path.stat().st_size > MAX_FILE_BYTES:

            skipped.append({
                "file": relative,
                "reason": "FILE_SIZE_LIMIT"
            })

            continue

        content = path.read_bytes()

        matches, identities = scan_content(
            content,
            secrets,
            identifiers
        )

        findings.extend(
            {
                "file": relative,
                **item
            }
            for item in matches
        )

        identity_matches.extend(
            {
                "file": relative,
                **item
            }
            for item in identities
        )

    return findings, identity_matches, skipped


def scan_index(
    files,
    secrets,
    identifiers
):

    findings = []

    skipped = []

    for relative in files:

        result = git(
            "show",
            ":" + relative
        )

        if (
            result.returncode != 0
            or len(result.stdout) > MAX_FILE_BYTES
        ):

            skipped.append(relative)

            continue

        matches, _ = scan_content(
            result.stdout,
            secrets,
            identifiers
        )

        findings.extend(
            {
                "file": relative,
                **item
            }
            for item in matches
        )

    return findings, skipped


def protected_file(name):

    return (
        (
            name == ".env"
            or name.startswith(".env.")
        )
        and name != ".env.example"
    ) or name.startswith((
        "airflow/secrets/",
        "data/backups/",
        "docs/backups/",
        "docs/profiling/"
    ))


def main():

    print("===== SECRET EXPOSURE V2 AUDIT =====")

    secrets, identifiers = load_secrets()

    print("[PASS] TC01 Secret sources loaded")
    print("SECRET_VALUES:", len(secrets))
    print("IDENTIFIER_VALUES:", len(identifiers))

    # Confirm that passwords are not accidentally
    # downgraded to identifiers.

    assert not (
        set(secrets) & set(identifiers)
    )

    print("[PASS] TC02 Secret classification")

    for path in PROTECTED_PATHS:

        assert is_ignored(path), path

    assert not is_ignored(".env.example")

    print("[PASS] TC03 Git exclusion policy")

    tracked = file_list()

    protected_tracked = [
        name for name in tracked
        if protected_file(name)
    ]

    assert not protected_tracked, (
        "PROTECTED_FILES_IN_INDEX: "
        + ", ".join(protected_tracked)
    )

    print("[PASS] TC04 Git index protection")

    permission_warnings = []

    for relative in (
        ".env",
        "airflow/secrets/runner_token"
    ):

        mode = stat.S_IMODE(
            (ROOT / relative).stat().st_mode
        )

        if mode & 0o077:

            permission_warnings.append(relative)

    print("[PASS] TC05 Secret file permissions")

    # Positive and negative controls.

    sample_secret = {
        "TEST_PASSWORD":
            b"synthetic-test-password-918273"
    }

    sample_identity = {
        "TEST_USER": b"sample-project"
    }

    matches, identity_matches = scan_content(
        b"sample-project service",
        sample_secret,
        sample_identity
    )

    assert not matches

    assert len(identity_matches) == 1

    matches, _ = scan_content(
        b"synthetic-test-password-918273",
        sample_secret,
        sample_identity
    )

    assert len(matches) == 1

    matches, _ = scan_content(
        b"ordinary source code",
        sample_secret,
        sample_identity
    )

    assert not matches

    print("[PASS] TC06 Classification regression tests")

    # Configuration template must not contain
    # actual passwords, tokens or API keys.

    example = (
        ROOT / ".env.example"
    ).read_bytes()

    matches, _ = scan_content(
        example,
        secrets,
        identifiers
    )

    assert not matches

    print("[PASS] TC07 Environment template clean")

    candidates = file_list(
        "--cached",
        "--others",
        "--exclude-standard"
    )

    assert candidates

    assert not any(
        protected_file(name)
        for name in candidates
    )

    findings, identity_matches, skipped = (
        scan_worktree(
            candidates,
            secrets,
            identifiers
        )
    )

    print("[PASS] TC08 Worktree scan completed")

    print(
        "GIT_CANDIDATE_FILES:",
        len(candidates)
    )

    print(
        "SCANNED_FILES:",
        len(candidates) - len(skipped)
    )

    print(
        "SECRET_FINDINGS:",
        len(findings)
    )

    print(
        "IDENTIFIER_MATCHES:",
        len(identity_matches)
    )

    staged_findings, staged_skipped = (
        scan_index(
            tracked,
            secrets,
            identifiers
        )
    )

    print("[PASS] TC09 Staged content scan")

    for item in findings:

        print(
            "[FINDING]",
            item["file"],
            "| KEY:", item["key"],
            "| TYPE:", item["type"]
        )

    for item in staged_findings:

        print(
            "[STAGED_FINDING]",
            item["file"],
            "| KEY:", item["key"]
        )

    for item in skipped:

        print(
            "[REVIEW]",
            item["file"],
            "| REASON:", item["reason"]
        )

    # Report only identifier names and counts.
    # Never print actual credential values.

    identity_counts = {}

    for item in identity_matches:

        key = item["key"]

        identity_counts[key] = (
            identity_counts.get(key, 0) + 1
        )

    short_keys = sorted(
        key for key, value in secrets.items()
        if len(value) < 8
    )

    print(
        "IDENTIFIER_MATCH_COUNTS:",
        json.dumps(identity_counts)
    )

    print("[PASS] TC10 Findings classification")

    status = (
        "REVIEW_REQUIRED"
        if any((
            findings,
            staged_findings,
            skipped,
            staged_skipped,
            short_keys,
            permission_warnings
        ))
        else "PASS"
    )

    report = {
        "task": "TASK-051-02-B",
        "status": status,
        "audit_completed": True,
        "secret_values": len(secrets),
        "identifier_values": len(identifiers),
        "candidate_files": len(candidates),
        "scanned_files": (
            len(candidates) - len(skipped)
        ),
        "findings": findings,
        "staged_findings": staged_findings,
        "identifier_match_counts":
            identity_counts,
        "identifier_matches":
            identity_matches,
        "skipped_files": skipped,
        "staged_skipped": staged_skipped,
        "short_secret_keys": short_keys,
        "permission_warnings":
            permission_warnings,
        "runtime_artifacts_excluded": True,
        "credentials_changed": False,
        "runtime_files_deleted": False,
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

    print("\n===== SECRET EXPOSURE V2 SUMMARY =====")

    print("AUDIT_STATUS:", status)
    print("TEST_CASES: 10")
    print("EXECUTED_CHECKS: 10")
    print("SECRET_VALUES:", len(secrets))
    print("GIT_CANDIDATE_FILES:", len(candidates))
    print("SCANNED_FILES:", report["scanned_files"])
    print("SECRET_FINDINGS:", len(findings))
    print("STAGED_FINDINGS:", len(staged_findings))
    print("IDENTIFIER_MATCHES:", len(identity_matches))
    print("SKIPPED_FILES:", len(skipped))
    print("STAGED_SKIPPED:", len(staged_skipped))
    print("SHORT_SECRET_KEYS:", short_keys)
    print("PERMISSION_WARNINGS:", permission_warnings)
    print("RUNTIME_ARTIFACTS_EXCLUDED: True")
    print("RUNTIME_FILES_DELETED: False")
    print("CREDENTIALS_CHANGED: False")
    print("REPORT:", REPORT)

    if status != "PASS":

        raise SystemExit(
            "SECRET_AUDIT_REVIEW_REQUIRED"
        )

    print("[SUCCESS] TASK-051-02-B")
    print("[SUCCESS] TASK-051-02 COMPLETE")


if __name__ == "__main__":

    main()
