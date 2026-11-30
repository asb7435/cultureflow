import ast
import json
import shutil
import re

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

HEALTH = ROOT / "scripts/monitoring/check_health.py"
POLICY = ROOT / "config/monitoring/resource_policy.json"

HEALTH_TEST = ROOT / "tests/test_service_health.py"
PROFILE_TEST = ROOT / "tests/test_resource_profile.py"
POLICY_TEST = ROOT / "tests/test_resource_policy.py"

TARGETS = [
    HEALTH,
    POLICY,
    HEALTH_TEST,
    PROFILE_TEST,
    POLICY_TEST
]

HEALTH_FUNCTION = '''
def check_culturelink():

    response = SESSION.get(
        "http://127.0.0.1:18501/_stcore/health",
        timeout=15,
        allow_redirects=False
    )

    assert response.status_code == 200

    assert response.text.strip().lower() == "ok"

    return {
        "http_status": response.status_code,
        "ready": True,
        "scope": "STREAMLIT_HTTP_READINESS"
    }


'''


def replace_exact(source, old, new):

    if old not in source:

        if new in source:
            return source

        raise RuntimeError(
            "EXPECTED_SOURCE_NOT_FOUND"
        )

    assert source.count(old) == 1, (
        "AMBIGUOUS_REPLACEMENT"
    )

    return source.replace(old, new, 1)


def find_assignment(source, name):

    tree = ast.parse(source)

    nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id == name
            for target in node.targets
        )
    ]

    assert len(nodes) == 1

    return nodes[0]


def upgrade_health(source):

    node = find_assignment(
        source, "EXPECTED_SERVICES"
    )

    services = ast.literal_eval(node.value)

    assert isinstance(services, set)

    if "culturelink" not in services:

        assert len(services) == 18

        services.add("culturelink")

        replacement = (
            "EXPECTED_SERVICES = {\n"
            + "".join(
                f"    {name!r},\n"
                for name in sorted(services)
            )
            + "}\n"
        )

        lines = source.splitlines(
            keepends=True
        )

        lines[
            node.lineno - 1:node.end_lineno
        ] = [replacement]

        source = "".join(lines)

    assert len(services) == 19

    if "def check_culturelink(" not in source:

        assert source.count(
            "CHECKS = {"
        ) == 1

        source = source.replace(
            "CHECKS = {",
            HEALTH_FUNCTION
            + "CHECKS = {\n"
            + '    "culturelink": check_culturelink,',
            1
        )

    checks = find_assignment(
        source, "CHECKS"
    )

    keys = {
        ast.literal_eval(key)
        for key in checks.value.keys
    }

    assert keys == services

    assert len(keys) == 19

    return source


def upgrade_policy(source):

    policy = json.loads(source)

    limits = policy[
        "recommended_memory_limits_mib"
    ]

    if "culturelink" not in limits:

        assert len(limits) == 18

        limits["culturelink"] = 512

    assert len(limits) == 19

    assert limits["culturelink"] == 512

    planned = policy.get(
        "planned_service_limits_mib", {}
    )

    if "streamlit" in planned:

        assert planned["streamlit"] == 512

        del planned["streamlit"]

    policy["policy_version"] = "1.1"

    assert policy["enforcement_mode"] == (
        "OBSERVE_ONLY"
    )

    assert policy["automatic_restart"] is False

    assert policy["automatic_container_stop"] is False

    return json.dumps(
        policy,
        ensure_ascii=False,
        indent=2
    ) + "\n"


def upgrade_health_test(source):

    replacements = [
        (
            "assert len(CHECKS) == 18",
            "assert len(CHECKS) == 19"
        ),
        (
            'assert live["service_count"] == 18',
            'assert live["service_count"] == 19'
        ),
        (
            "if healthy == 18",
            "if healthy == 19"
        ),
        (
            '"service_count": 18',
            '"service_count": 19'
        ),
        (
            "SERVICE_COUNT: 18",
            "SERVICE_COUNT: 19"
        )
    ]

    for old, new in replacements:

        source = replace_exact(
            source, old, new
        )

    return source


def upgrade_profile_test(source):

    # Target only the known running-service
    # assertion discovered during inventory.

    old = ") == 17"
    new = ") == 18"

    return replace_exact(
        source, old, new
    )


def upgrade_policy_test(source):

    source = replace_exact(
        source,
        'assert len(live["services"]) == 17',
        'assert len(live["services"]) == 18'
    )

    # Update exact policy-version assertions
    # if the existing tests contain them.

    source = re.sub(
        r'(\["policy_version"\]\s*==\s*)'
        r'(["\'])1\.0\2',
        lambda match: (
            match.group(1)
            + match.group(2)
            + "1.1"
            + match.group(2)
        ),
        source
    )

    return source


def write_atomic(path, source):

    temporary = path.with_suffix(
        path.suffix + ".upgrade.tmp"
    )

    temporary.write_text(
        source,
        encoding="utf-8"
    )

    temporary.chmod(
        path.stat().st_mode & 0o777
    )

    temporary.replace(path)


def main():

    print("===== HEALTH AND RESOURCE UPGRADE =====")

    prerequisite = json.loads(
        (
            ROOT / "docs/profiling"
            / "management_cli_v2_report.json"
        ).read_text(encoding="utf-8")
    )

    assert prerequisite["status"] == "PASS"
    assert prerequisite["passed"] == 12

    print("[PASS] CLI upgrade prerequisites")

    original = {
        path: path.read_text(
            encoding="utf-8"
        )
        for path in TARGETS
    }

    updated = {
        HEALTH: upgrade_health(original[HEALTH]),
        POLICY: upgrade_policy(original[POLICY]),
        HEALTH_TEST: upgrade_health_test(
            original[HEALTH_TEST]
        ),
        PROFILE_TEST: upgrade_profile_test(
            original[PROFILE_TEST]
        ),
        POLICY_TEST: upgrade_policy_test(
            original[POLICY_TEST]
        )
    }

    for path, source in updated.items():

        if path.suffix == ".py":

            compile(
                source, str(path), "exec"
            )

        elif path.suffix == ".json":

            json.loads(source)

    print("[PASS] Updated source syntax")

    backup = (
        ROOT / "data/backups/service"
        / datetime.now().strftime(
            "health_resource_%Y%m%d_%H%M%S_%f"
        )
    )

    backup.mkdir(parents=True)

    for path in TARGETS:

        destination = (
            backup / path.relative_to(ROOT)
        )

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        shutil.copy2(path, destination)

    print("[PASS] Original source backup")
    print("BACKUP:", backup)

    try:

        for path, source in updated.items():

            write_atomic(path, source)

    except Exception:

        for path in TARGETS:

            shutil.copy2(
                backup / path.relative_to(ROOT),
                path
            )

        raise

    for path, source in updated.items():

        assert path.read_text(
            encoding="utf-8"
        ) == source

    print("[PASS] Health inventory updated")
    print("[PASS] CultureLink HTTP check registered")
    print("[PASS] Resource policy updated")
    print("[PASS] Existing regression tests updated")

    print("HEALTH_SERVICES: 19")
    print("RESOURCE_POLICY_SERVICES: 19")
    print("RUNNING_SERVICES: 18")
    print("CULTURELINK_LIMIT_MIB: 512")
    print("POLICY_VERSION: 1.1")
    print("ENFORCEMENT_MODE: OBSERVE_ONLY")


if __name__ == "__main__":
    main()
