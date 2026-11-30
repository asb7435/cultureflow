import sys
import re
import json
import time
import statistics
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "scripts/maintenance")
)

from prepare_catalog_migration import (
    get_active_runs,
    get_runner_states
)

REPORT = (
    ROOT
    / "docs/profiling/resource_profile_report.json"
)

SAMPLE_COUNT = 12
SAMPLE_INTERVAL = 5

MIB = 1024 ** 2
GIB = 1024 ** 3

PROPOSED_LIMITS_MIB = {
    "trino": 3072,
    "ollama": 3072,
    "spark-runner": 3072,
    "spark": 3072,
    "debezium": 1024,
    "kafka": 768,
    "mysql": 768,
    "minio": 512,
    "iceberg-rest": 512,
    "airflow-scheduler": 512,
    "airflow-dag-processor": 512,
    "airflow-api-server": 512,
    "airflow-postgres": 512,
    "airflow-init": 1024,
    "ingestion-runner": 256,
    "vector-runner": 512,
    "qdrant": 512,
    "mysql-proxy": 64
}

UNITS = {
    "B": 1,
    "kB": 1000,
    "KB": 1000,
    "MB": 1000 ** 2,
    "GB": 1000 ** 3,
    "TB": 1000 ** 4,
    "KiB": 1024,
    "MiB": MIB,
    "GiB": GIB,
    "TiB": 1024 ** 4
}


def run(*args, timeout=120):

    result = subprocess.run(
        list(args),
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(
            "COMMAND_FAILED: "
            + " ".join(args[:4])
        )

    return result.stdout.strip()


def parse_bytes(value):

    match = re.fullmatch(
        r"\s*(\d+(?:\.\d+)?)\s*([A-Za-z]+)\s*",
        value
    )

    assert match, "INVALID_MEMORY_UNIT"

    number, unit = match.groups()

    assert unit in UNITS, unit

    return int(
        float(number) * UNITS[unit]
    )


def host_memory():

    values = {}

    for line in Path("/proc/meminfo").read_text().splitlines():

        match = re.match(
            r"^(\w+):\s+(\d+)\s+kB$",
            line
        )

        if match:

            key, value = match.groups()

            values[key] = int(value) * 1024

    required = {
        "MemTotal",
        "MemAvailable",
        "SwapTotal",
        "SwapFree"
    }

    assert required <= set(values)

    return {
        "total_mib":
            values["MemTotal"] / MIB,

        "available_mib":
            values["MemAvailable"] / MIB,

        "swap_total_mib":
            values["SwapTotal"] / MIB,

        "swap_used_mib":
            (
                values["SwapTotal"]
                - values["SwapFree"]
            ) / MIB
    }


def inspect_project():

    ids = run(
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=cultureflow"
    ).splitlines()

    assert ids

    containers = json.loads(
        run("docker", "inspect", *ids)
    )

    result = {}

    for info in containers:

        service = info["Config"]["Labels"][
            "com.docker.compose.service"
        ]

        assert service not in result

        result[service] = {
            "id": info["Id"],
            "container": info["Name"].lstrip("/"),
            "running": info["State"]["Running"],
            "state": info["State"]["Status"],
            "oom_killed": info["State"]["OOMKilled"],
            "restart_count": info["RestartCount"],
            "memory_limit_bytes":
                info["HostConfig"]["Memory"],
            "nano_cpus":
                info["HostConfig"].get(
                    "NanoCpus", 0
                )
        }

    return result


def read_stats(containers):

    ids = [
        item["id"]
        for item in containers.values()
        if item["running"]
    ]

    output = run(
        "docker", "stats",
        "--no-stream",
        "--format", "{{json .}}",
        *ids,
        timeout=30
    )

    by_name = {
        item["container"]: service
        for service, item in containers.items()
    }

    rows = {}

    for line in output.splitlines():

        item = json.loads(line)

        name = by_name[item["Name"]]

        used, limit = item["MemUsage"].split(
            "/", 1
        )

        rows[name] = {
            "memory_mib":
                parse_bytes(used) / MIB,

            "reported_limit_mib":
                parse_bytes(limit) / MIB,

            "cpu_percent":
                float(
                    item["CPUPerc"].rstrip("%")
                )
        }

    expected = {
        service
        for service, item in containers.items()
        if item["running"]
    }

    assert set(rows) == expected

    return rows


def gpu_memory():

    try:

        result = run(
            "nvidia-smi",
            "--query-gpu=memory.total,memory.used,utilization.gpu",
            "--format=csv,noheader,nounits",
            timeout=15
        )

    except (
        RuntimeError,
        FileNotFoundError,
        subprocess.TimeoutExpired
    ):

        return []

    rows = []

    for line in result.splitlines():

        total, used, utilization = [
            value.strip()
            for value in line.split(",")
        ]

        try:

            rows.append({
                "total_mib": int(total),
                "used_mib": int(used),
                "utilization_percent":
                    int(utilization)
            })

        except ValueError:

            continue

    return rows


def rounded(value):

    return round(value, 2)


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def main():

    started = time.monotonic()

    print("===== RESOURCE PROFILING =====")

    # TC01: Expected project services.

    before = inspect_project()

    assert set(before) == set(
        PROPOSED_LIMITS_MIB
    )

    assert sum(
        item["running"]
        for item in before.values()
    ) == 18

    print("[PASS] TC01 Project inventory")

    # TC02: Host memory inventory.

    initial_host = host_memory()

    assert initial_host["total_mib"] > 0

    print("[PASS] TC02 Host resource inventory")

    # TC03: Runtime unit parsing controls.

    assert parse_bytes("1GiB") == GIB
    assert parse_bytes("512MiB") == 512 * MIB
    assert parse_bytes("64kB") == 64000

    print("[PASS] TC03 Memory unit parsing")

    # TC04: Current workload.

    active_before = get_active_runs()
    runners_before = get_runner_states()

    print("[PASS] TC04 Workload inventory")

    print(
        "ACTIVE_DAG_RUNS_BEFORE:",
        sum(
            len(rows)
            for rows in active_before.values()
        )
    )

    # TC05: Observe resources without workload changes.

    samples = []

    print("\n===== RESOURCE SAMPLING =====")

    sampling_started = time.monotonic()

    for index in range(SAMPLE_COUNT):

        sample = {
            "sample": index + 1,
            "timestamp": timestamp(),
            "host": host_memory(),
            "gpu": gpu_memory(),
            "services": read_stats(before)
        }

        samples.append(sample)

        total_memory = sum(
            item["memory_mib"]
            for item in sample["services"].values()
        )

        print(
            f"SAMPLE {index + 1:02d}/{SAMPLE_COUNT}",
            "| CONTAINER_MEM_MIB:",
            rounded(total_memory),
            "| HOST_AVAILABLE_MIB:",
            rounded(
                sample["host"]["available_mib"]
            ),
            "| SWAP_USED_MIB:",
            rounded(
                sample["host"]["swap_used_mib"]
            ),
            flush=True
        )

        deadline = (
            sampling_started
            + (index + 1) * SAMPLE_INTERVAL
        )

        time.sleep(
            max(
                0,
                deadline - time.monotonic()
            )
        )

    assert len(samples) == SAMPLE_COUNT

    print("[PASS] TC05 Resource samples collected")

    # TC06: Container resource statistics.

    profiles = []

    for service, item in before.items():

        if not item["running"]:
            continue

        memory = [
            sample["services"][service]["memory_mib"]
            for sample in samples
        ]

        cpu = [
            sample["services"][service]["cpu_percent"]
            for sample in samples
        ]

        peak = max(memory)

        proposed = PROPOSED_LIMITS_MIB[
            service
        ]

        headroom = proposed - peak

        current_limit = (
            item["memory_limit_bytes"] / MIB
            if item["memory_limit_bytes"] > 0
            else None
        )

        profile = {
            "service": service,
            "memory_average_mib":
                rounded(statistics.mean(memory)),
            "memory_peak_mib":
                rounded(peak),
            "cpu_average_percent":
                rounded(statistics.mean(cpu)),
            "cpu_peak_percent":
                rounded(max(cpu)),
            "current_limit_mib":
                current_limit,
            "proposed_limit_mib":
                proposed,
            "proposed_headroom_mib":
                rounded(headroom),
            "observed_peak_to_limit_percent":
                rounded(peak / proposed * 100),
            "policy_review_required":
                peak >= proposed * 0.8
        }

        profiles.append(profile)

    profiles.sort(
        key=lambda item:
            item["memory_peak_mib"],
        reverse=True
    )

    print("[PASS] TC06 Resource statistics")

    print("\n===== SERVICE RESOURCE PROFILE =====")

    for item in profiles:

        print(
            f'{item["service"]:24}'
            f' | AVG={item["memory_average_mib"]:8.2f}'
            f' | PEAK={item["memory_peak_mib"]:8.2f}'
            f' | LIMIT_DRAFT={item["proposed_limit_mib"]:4}'
            f' | CPU_PEAK={item["cpu_peak_percent"]:7.2f}%'
        )

    # TC07: Host memory pressure indicators.

    available = [
        sample["host"]["available_mib"]
        for sample in samples
    ]

    swap = [
        sample["host"]["swap_used_mib"]
        for sample in samples
    ]

    host_summary = {
        "total_mib":
            rounded(initial_host["total_mib"]),
        "available_min_mib":
            rounded(min(available)),
        "available_average_mib":
            rounded(statistics.mean(available)),
        "swap_total_mib":
            rounded(initial_host["swap_total_mib"]),
        "swap_used_peak_mib":
            rounded(max(swap)),
        "swap_change_mib":
            rounded(swap[-1] - swap[0])
    }

    print("[PASS] TC07 Host memory statistics")

    # TC08: GPU memory statistics.

    gpu_samples = [
        gpu
        for sample in samples
        for gpu in sample["gpu"]
    ]

    gpu_summary = {
        "available": bool(gpu_samples),
        "peak_used_mib": (
            max(
                item["used_mib"]
                for item in gpu_samples
            )
            if gpu_samples else None
        ),
        "total_mib": (
            gpu_samples[0]["total_mib"]
            if gpu_samples else None
        )
    }

    print("[PASS] TC08 GPU inventory completed")

    # TC09: No newly observed OOM or restarts.

    after = inspect_project()

    assert set(after) == set(before)

    restarted = []
    new_oom = []
    historical_oom = []

    for service, item in after.items():

        old = before[service]

        if (
            item["id"] != old["id"]
            or item["restart_count"]
            != old["restart_count"]
            or item["running"] != old["running"]
        ):

            restarted.append(service)

        if item["oom_killed"]:

            historical_oom.append(service)

            if not old["oom_killed"]:

                new_oom.append(service)

    assert not restarted, restarted
    assert not new_oom, new_oom

    print("[PASS] TC09 Container lifecycle stability")

    # TC10: Resource policy feasibility.

    total_limits = sum(
        PROPOSED_LIMITS_MIB.values()
    )

    review = [
        item["service"]
        for item in profiles
        if item["policy_review_required"]
    ]

    unlimited = [
        service
        for service, item in after.items()
        if item["memory_limit_bytes"] == 0
    ]

    active_after = get_active_runs()
    runners_after = get_runner_states()

    print("[PASS] TC10 Policy feasibility inventory")

    report = {
        "task": "TASK-051-04-A",
        "status": "PASS",
        "scope": "OBSERVATIONAL_PROFILE",
        "test_cases": 10,
        "passed": 10,
        "failed": 0,
        "sample_count": len(samples),
        "sample_interval_seconds":
            SAMPLE_INTERVAL,
        "host_memory": host_summary,
        "gpu_memory": gpu_summary,
        "service_profiles": profiles,
        "proposed_limits_mib":
            PROPOSED_LIMITS_MIB,
        "proposed_total_limits_mib":
            total_limits,
        "services_without_memory_limit":
            unlimited,
        "services_requiring_policy_review":
            review,
        "historical_oom_flags":
            historical_oom,
        "new_oom_flags":
            new_oom,
        "active_dag_runs_before":
            active_before,
        "active_dag_runs_after":
            active_after,
        "runner_states_before":
            runners_before,
        "runner_states_after":
            runners_after,
        "container_lifecycle_changes":
            restarted,
        "resource_limits_changed": False,
        "stress_test_performed": False,
        "samples": samples,
        "duration_seconds": rounded(
            time.monotonic() - started
        ),
        "checked_at": timestamp()
    }

    REPORT.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== RESOURCE PROFILE SUMMARY =====")

    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")
    print("SAMPLES:", len(samples))

    print(
        "HOST_TOTAL_MIB:",
        host_summary["total_mib"]
    )

    print(
        "HOST_MIN_AVAILABLE_MIB:",
        host_summary["available_min_mib"]
    )

    print(
        "SWAP_PEAK_MIB:",
        host_summary["swap_used_peak_mib"]
    )

    print(
        "SWAP_CHANGE_MIB:",
        host_summary["swap_change_mib"]
    )

    print(
        "GPU_PEAK_USED_MIB:",
        gpu_summary["peak_used_mib"]
    )

    print(
        "PROPOSED_TOTAL_LIMITS_MIB:",
        total_limits
    )

    print(
        "UNLIMITED_SERVICES:",
        len(unlimited)
    )

    print(
        "POLICY_REVIEW_SERVICES:",
        review
    )

    print(
        "HISTORICAL_OOM_FLAGS:",
        historical_oom
    )

    print(
        "NEW_OOM_FLAGS:",
        new_oom
    )

    print("CONTAINERS_RESTARTED: 0")
    print("RESOURCE_LIMITS_CHANGED: False")
    print("REPORT:", REPORT)

    print("[SUCCESS] TASK-051-04-A")


if __name__ == "__main__":

    main()
