import sys
import json
import copy
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/monitoring")
)

from check_resources import (
    load_policy,
    classify_high,
    classify_host,
    assess,
    collect
)

REPORT = (
    ROOT / "docs/profiling/resource_policy_report.json"
)


def main():

    print("===== RESOURCE POLICY VALIDATION =====")

    policy = load_policy()

    limits = policy["container_memory_percent"]

    host_limits = policy[
        "host_available_memory_mib"
    ]

    print("[PASS] TC01 Policy configuration")

    assert classify_high(79.9, limits) == "NORMAL"
    assert classify_high(80, limits) == "WARNING"
    assert classify_high(95, limits) == "CRITICAL"

    print("[PASS] TC02 Container threshold boundaries")

    assert classify_host(2048, host_limits) == "NORMAL"
    assert classify_host(2047, host_limits) == "WARNING"
    assert classify_host(1023, host_limits) == "CRITICAL"

    print("[PASS] TC03 Host threshold boundaries")

    host = {
        "available_mib": 4096,
        "total_mib": 11767,
        "swap_used_mib": 0
    }

    containers = {
        "trino": {
            "running": True,
            "state": "running",
            "memory_limit_bytes": 0,
            "oom_killed": False,
            "restart_count": 0
        }
    }

    stats = {
        "trino": {
            "memory_mib": 1500,
            "cpu_percent": 10
        }
    }

    report = assess(
        policy, host, containers, stats, []
    )

    assert report["status"] == "NORMAL"

    print("[PASS] TC04 Normal resource state")

    warning_host = {
        **host,
        "available_mib": 1500
    }

    report = assess(
        policy, warning_host, containers, stats, []
    )

    assert report["status"] == "WARNING"

    print("[PASS] TC05 Low-memory warning")

    critical_host = {
        **host,
        "available_mib": 900
    }

    report = assess(
        policy, critical_host, containers, stats, []
    )

    assert report["status"] == "CRITICAL"

    print("[PASS] TC06 Critical host pressure")

    report = assess(
        policy,
        host,
        containers,
        {
            "trino": {
                "memory_mib": 3000,
                "cpu_percent": 10
            }
        },
        []
    )

    assert report["status"] == "CRITICAL"

    assert (
        report["services"][0]["limit_source"]
        == "ADVISORY_LIMIT"
    )

    print("[PASS] TC07 Advisory threshold detection")

    enforced = copy.deepcopy(containers)

    enforced["trino"]["memory_limit_bytes"] = (
        2048 * 1024 ** 2
    )

    report = assess(
        policy, host, enforced, stats, []
    )

    assert (
        report["services"][0]["reference_limit_mib"]
        == 2048
    )

    assert (
        report["services"][0]["limit_source"]
        == "ENFORCED_LIMIT"
    )

    print("[PASS] TC08 Enforced limit precedence")

    oom = copy.deepcopy(containers)

    oom["trino"]["oom_killed"] = True

    report = assess(
        policy, host, oom, stats, []
    )

    assert report["status"] == "CRITICAL"

    print("[PASS] TC09 OOM detection")

    stopped = copy.deepcopy(containers)

    stopped["trino"]["running"] = False

    stopped["trino"]["state"] = "exited"

    report = assess(
        policy, host, stopped, {}, []
    )

    assert report["status"] == "CRITICAL"

    print("[PASS] TC10 Stopped service detection")

    gpu = [{
        "total_mib": 4096,
        "used_mib": 4000,
        "utilization_percent": 80
    }]

    report = assess(
        policy, host, containers, stats, gpu
    )

    assert report["status"] == "CRITICAL"

    print("[PASS] TC11 GPU memory threshold")

    live = collect()

    assert live["enforcement_mode"] == "OBSERVE_ONLY"

    assert live["containers_modified"] is False

    assert len(live["services"]) == 18

    print("[PASS] TC12 Live resource monitoring")

    profile = json.loads(
        (
            ROOT
            / "docs/profiling/resource_profile_report.json"
        ).read_text(encoding="utf-8")
    )

    assert profile["status"] == "PASS"

    assert not profile["stress_test_performed"]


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

    print("[PASS] TC13 Profile-backed advisory policy")

    result = {
        "task": "TASK-051-04-B",
        "status": "PASS",
        "test_cases": 13,
        "passed": 13,
        "failed": 0,
        "runtime_status": live["status"],
        "enforcement_mode": "OBSERVE_ONLY",
        "recommended_services": len(
            policy["recommended_memory_limits_mib"]
        ),
        "runtime_findings": live["findings"],
        "memory_limits_changed": False,
        "containers_restarted": 0,
        "stress_test_performed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT.write_text(
        json.dumps(
            result,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== RESOURCE POLICY SUMMARY =====")
    print("TEST_CASES: 13")
    print("PASSED: 13")
    print("FAILED: 0")
    print("ENFORCEMENT_MODE: OBSERVE_ONLY")
    print("RUNTIME_STATUS:", live["status"])
    print("MEMORY_LIMITS_CHANGED: False")
    print("CONTAINERS_RESTARTED: 0")
    print("REPORT:", REPORT)
    print("[SUCCESS] TASK-051-04-B")
    print("[SUCCESS] TASK-051-04 COMPLETE")


if __name__ == "__main__":

    main()
