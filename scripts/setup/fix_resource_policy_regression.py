import ast
import json
import hashlib
import shutil
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]

TARGET = ROOT / "tests/test_resource_policy.py"

POLICY = (
    ROOT / "config/monitoring/resource_policy.json"
)

PROFILE = (
    ROOT / "docs/profiling/resource_profile_report.json"
)

REPORT = (
    ROOT / "docs/profiling"
    / "resource_policy_regression_fix_report.json"
)

MARKER = "# Resource policy V1.1 evidence contract"

REPLACEMENT = '''
    # Resource policy V1.1 evidence contract

    historical_limits = profile["proposed_limits_mib"]

    current_limits = policy[
        "recommended_memory_limits_mib"
    ]

    assert len(historical_limits) == 18
    assert len(current_limits) == 19

    assert set(current_limits) - set(
        historical_limits
    ) == {"culturelink"}

    assert not (
        set(historical_limits) - set(current_limits)
    )

    assert {
        name: current_limits[name]
        for name in historical_limits
    } == historical_limits

    assert current_limits["culturelink"] == 512

    import subprocess

    runtime_limit = subprocess.check_output(
        [
            "docker", "inspect",
            "--format", "{{.HostConfig.Memory}}",
            "cultureflow-culturelink"
        ],
        text=True,
        timeout=30
    ).strip()

    assert int(runtime_limit) == 512 * 1024 ** 2

    print(
        "[PASS] Historical advisory limits preserved: 18/18"
    )

    print(
        "[PASS] CultureLink deployed memory limit: 512 MiB"
    )
'''


def digest(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def main():

    print("===== RESOURCE POLICY REGRESSION FIX =====")

    profile_hash = digest(PROFILE)

    profile = read_json(PROFILE)
    policy = read_json(POLICY)

    assert profile["status"] == "PASS"

    assert not profile["stress_test_performed"]

    assert policy["policy_version"] == "1.1"

    historical = profile["proposed_limits_mib"]

    current = policy[
        "recommended_memory_limits_mib"
    ]

    assert len(historical) == 18
    assert len(current) == 19

    assert set(current) - set(historical) == {
        "culturelink"
    }

    assert set(historical) <= set(current)

    assert all(
        current[name] == value
        for name, value in historical.items()
    )

    assert current["culturelink"] == 512

    print("[PASS] TC01 Historical policy reconciliation")

    memory = subprocess.check_output(
        [
            "docker", "inspect",
            "--format", "{{.HostConfig.Memory}}",
            "cultureflow-culturelink"
        ],
        text=True,
        timeout=30
    ).strip()

    assert int(memory) == 512 * 1024 ** 2

    print("[PASS] TC02 Actual CultureLink memory limit")

    source = TARGET.read_text(
        encoding="utf-8"
    )

    if MARKER not in source:

        tree = ast.parse(source)

        expected = ast.parse(
            'assert policy["recommended_memory_limits_mib"] '
            '== profile["proposed_limits_mib"]'
        ).body[0]

        matches = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Assert)
            and ast.dump(node) == ast.dump(expected)
        ]

        assert len(matches) == 1, (
            "UNEXPECTED_TEST_STRUCTURE"
        )

        assertion = matches[0]

        lines = source.splitlines(
            keepends=True
        )

        lines[
            assertion.lineno - 1:
            assertion.end_lineno
        ] = [REPLACEMENT]

        updated = "".join(lines)

        compile(
            updated,
            str(TARGET),
            "exec"
        )

        backup = (
            ROOT / "data/backups/service"
            / datetime.now().strftime(
                "resource_policy_regression_%Y%m%d_%H%M%S_%f"
            )
        )

        backup.mkdir(parents=True)

        shutil.copy2(
            TARGET,
            backup / TARGET.name
        )

        temporary = TARGET.with_suffix(
            ".py.tmp"
        )

        temporary.write_text(
            updated,
            encoding="utf-8"
        )

        temporary.chmod(
            TARGET.stat().st_mode & 0o777
        )

        temporary.replace(TARGET)

        print("[PASS] TC03 Regression contract corrected")
        print("BACKUP:", backup)

    else:

        print("[PASS] TC03 Correction already applied")

    assert digest(PROFILE) == profile_hash

    print("[PASS] TC04 Historical evidence preserved")

    report = {
        "task": "TASK-052-07-C-02",
        "status": "PASS",
        "test_cases": 4,
        "passed": 4,
        "failed": 0,
        "historical_profile_services": 18,
        "current_policy_services": 19,
        "historical_limits_unchanged": True,
        "culturelink_policy_limit_mib": 512,
        "culturelink_runtime_limit_mib": 512,
        "historical_profile_sha256": profile_hash,
        "historical_profile_modified": False,
        "docker_limits_modified": False,
        "regression_test_updated": True,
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

    print("\n===== REGRESSION FIX SUMMARY =====")
    print("STATUS: PASS")
    print("CHECKS: 4/4")
    print("HISTORICAL_PROFILE_MODIFIED: False")
    print("DOCKER_LIMITS_MODIFIED: False")
    print("REPORT:", REPORT)


if __name__ == "__main__":
    main()
