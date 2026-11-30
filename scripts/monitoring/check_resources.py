import sys
import json
import argparse

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "tests"))

from test_resource_profile import (
    host_memory,
    inspect_project,
    read_stats,
    gpu_memory
)

POLICY_PATH = (
    ROOT / "config/monitoring/resource_policy.json"
)

REPORT_PATH = (
    ROOT / "docs/profiling/resource_monitor_report.json"
)

MIB = 1024 ** 2

SEVERITY = {
    "NORMAL": 0,
    "WARNING": 1,
    "CRITICAL": 2
}


def load_policy():

    policy = json.loads(
        POLICY_PATH.read_text(encoding="utf-8")
    )

    assert policy["enforcement_mode"] == "OBSERVE_ONLY"

    assert policy["automatic_restart"] is False

    assert policy["automatic_container_stop"] is False

    host = policy["host_available_memory_mib"]

    assert (
        0 < host["critical_below"]
        < host["warning_below"]
    )

    for name in (
        "container_memory_percent",
        "gpu_memory_percent"
    ):

        limits = policy[name]

        assert (
            0 < limits["warning_at"]
            < limits["critical_at"] <= 100
        )

    assert all(
        type(value) is int and value > 0
        for value in policy[
            "recommended_memory_limits_mib"
        ].values()
    )

    return policy


def classify_high(value, limits):

    if value >= limits["critical_at"]:
        return "CRITICAL"

    if value >= limits["warning_at"]:
        return "WARNING"

    return "NORMAL"


def classify_host(available, limits):

    if available < limits["critical_below"]:
        return "CRITICAL"

    if available < limits["warning_below"]:
        return "WARNING"

    return "NORMAL"


def assess(policy, host, containers, stats, gpu):

    findings = []

    host_level = classify_host(
        host["available_mib"],
        policy["host_available_memory_mib"]
    )

    if host_level != "NORMAL":

        findings.append({
            "component": "HOST_MEMORY",
            "severity": host_level,
            "reason": "LOW_AVAILABLE_MEMORY"
        })

    rows = []

    for name, container in sorted(containers.items()):

        if (
            name == "airflow-init"
            and container["state"] == "exited"
            and not container["oom_killed"]
        ):
            continue

        if not container["running"]:

            findings.append({
                "component": name,
                "severity": "CRITICAL",
                "reason": "CONTAINER_NOT_RUNNING"
            })

            continue

        current = stats[name]

        recommended = policy[
            "recommended_memory_limits_mib"
        ].get(name)

        enforced = (
            container["memory_limit_bytes"] / MIB
            if container["memory_limit_bytes"] > 0
            else None
        )

        reference = (
            enforced
            if enforced is not None
            else recommended
        )

        source = (
            "ENFORCED_LIMIT"
            if enforced is not None
            else "ADVISORY_LIMIT"
        )

        percentage = (
            current["memory_mib"] / reference * 100
            if reference
            else None
        )

        level = "NORMAL"

        if percentage is not None:

            level = classify_high(
                percentage,
                policy["container_memory_percent"]
            )

        if container["oom_killed"]:

            level = "CRITICAL"

            findings.append({
                "component": name,
                "severity": level,
                "reason": "OOM_KILLED_FLAG"
            })

        elif level != "NORMAL":

            findings.append({
                "component": name,
                "severity": level,
                "reason": (
                    "MEMORY_THRESHOLD_" + source
                )
            })

        rows.append({
            "service": name,
            "memory_mib": round(
                current["memory_mib"], 2
            ),
            "cpu_percent": current["cpu_percent"],
            "reference_limit_mib": reference,
            "limit_source": source,
            "memory_percent": (
                round(percentage, 2)
                if percentage is not None
                else None
            ),
            "restart_count": container["restart_count"],
            "oom_killed": container["oom_killed"],
            "status": level
        })

    gpu_rows = []

    for index, item in enumerate(gpu):

        if item["total_mib"] <= 0:
            continue

        percentage = (
            item["used_mib"]
            / item["total_mib"] * 100
        )

        level = classify_high(
            percentage,
            policy["gpu_memory_percent"]
        )

        gpu_rows.append({
            **item,
            "gpu_index": index,
            "memory_percent": round(percentage, 2),
            "status": level
        })

        if level != "NORMAL":

            findings.append({
                "component": f"GPU_{index}",
                "severity": level,
                "reason": "VRAM_THRESHOLD"
            })

    overall = max(
        ["NORMAL"] + [
            item["severity"]
            for item in findings
        ],
        key=lambda item: SEVERITY[item]
    )

    return {
        "status": overall,
        "host_status": host_level,
        "host": host,
        "services": rows,
        "gpu": gpu_rows,
        "findings": findings
    }


def collect():

    policy = load_policy()

    containers = inspect_project()

    expected = set(
        policy["recommended_memory_limits_mib"]
    )

    assert expected == set(containers), (
        "PROJECT_SERVICE_INVENTORY_CHANGED"
    )

    stats = read_stats(containers)

    report = assess(
        policy,
        host_memory(),
        containers,
        stats,
        gpu_memory()
    )

    report.update({
        "policy_version": policy["policy_version"],
        "enforcement_mode": policy["enforcement_mode"],
        "containers_modified": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    })

    return report


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit nonzero on WARNING or CRITICAL"
    )

    args = parser.parse_args()

    report = collect()

    REPORT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    REPORT_PATH.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("===== RESOURCE MONITOR =====")

    print("MODE:", report["enforcement_mode"])

    print(
        "HOST_AVAILABLE_MIB:",
        round(report["host"]["available_mib"], 2)
    )

    print(
        "SWAP_USED_MIB:",
        round(report["host"]["swap_used_mib"], 2)
    )

    for row in report["services"]:

        print(
            f'{row["service"]:24}'
            f' | MEM={row["memory_mib"]:8.2f} MiB'
            f' | LIMIT={row["reference_limit_mib"]}'
            f' | {row["limit_source"]}'
            f' | {row["status"]}'
        )

    for item in report["findings"]:

        print(
            f'[{item["severity"]}]',
            item["component"],
            item["reason"]
        )

    print("\n===== MONITOR SUMMARY =====")

    print("SYSTEM_STATUS:", report["status"])
    print("FINDINGS:", len(report["findings"]))
    print("CONTAINERS_MODIFIED: False")
    print("REPORT:", REPORT_PATH)

    if args.strict:

        sys.exit(
            SEVERITY[report["status"]]
        )


if __name__ == "__main__":

    main()
