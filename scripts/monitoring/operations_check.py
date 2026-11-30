import sys
import json
import time
import argparse
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "scripts/monitoring"))
sys.path.insert(0, str(ROOT / "scripts/maintenance"))

import check_health
import check_resources

from prepare_catalog_migration import (
    get_pause_states,
    save_json
)

REPORT_DIR = ROOT / "docs/profiling"

REPORT = (
    REPORT_DIR / "operations_check_report.json"
)

SECURITY_TESTS = [
    (
        "ENVIRONMENT",
        "test_environment_configuration.py",
        "environment_configuration_report.json"
    ),
    (
        "SECRET_EXPOSURE",
        "test_secret_exposure_v2.py",
        "secret_exposure_v2_report.json"
    ),
    (
        "NETWORK_SECURITY",
        "test_network_security_v2.py",
        "network_security_v2_report.json"
    )
]

EXPECTED_DAGS = {
    "cultureflow_bronze_silver": False,
    "cultureflow_cdc_pipeline": False
}

SEVERITY = {
    "NORMAL": 0,
    "WARNING": 1,
    "CRITICAL": 2
}


def timestamp():

    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def load_report(filename):

    return json.loads(
        (REPORT_DIR / filename).read_text(
            encoding="utf-8"
        )
    )


def run_security_test(
    component,
    filename,
    report_name
):

    started = time.monotonic()

    log_path = (
        REPORT_DIR
        / f"operations_{component.lower()}.txt"
    )

    try:

        with log_path.open(
            "w",
            encoding="utf-8"
        ) as log:

            result = subprocess.run(
                [
                    sys.executable,
                    "-u",
                    str(ROOT / "tests" / filename)
                ],
                cwd=ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=180
            )

        if result.returncode != 0:

            return {
                "component": component,
                "status": "CRITICAL",
                "reason": "SECURITY_TEST_FAILED",
                "log": str(
                    log_path.relative_to(ROOT)
                )
            }

        report = load_report(report_name)

        assert report["status"] == "PASS"

        return {
            "component": component,
            "status": "NORMAL",
            "reason": "VALIDATION_PASSED",
            "duration_ms": round(
                (time.monotonic() - started) * 1000,
                2
            )
        }

    except Exception as error:

        return {
            "component": component,
            "status": "CRITICAL",
            "reason": type(error).__name__
        }


def evaluate_component(component, check):

    started = time.monotonic()

    try:

        result = check()

        assert result["status"] in SEVERITY

    except Exception as error:

        result = {
            "status": "CRITICAL",
            "reason": type(error).__name__
        }

    return {
        "component": component,
        **result,
        "duration_ms": round(
            (time.monotonic() - started) * 1000,
            2
        )
    }


def check_resource_status():

    result = check_resources.collect()

    return {
        "status": result["status"],
        "host_available_mib": round(
            result["host"]["available_mib"], 2
        ),
        "service_count": len(
            result["services"]
        ),
        "findings": result["findings"],
        "enforcement_mode":
            result["enforcement_mode"]
    }


def check_service_status():

    result = check_health.collect()

    status_map = {
        "HEALTHY": "NORMAL",
        "DEGRADED": "WARNING",
        "UNHEALTHY": "CRITICAL"
    }

    return {
        "status": status_map[result["status"]],
        "service_count": result["service_count"],
        "healthy_count": result["healthy_count"],
        "unhealthy_count": result["unhealthy_count"],
        "unhealthy_services": [
            row["service"]
            for row in result["services"]
            if row["status"] == "UNHEALTHY"
        ]
    }


def check_catalog_evidence():

    import hashlib

    deployment = load_report(
        "deployment_final_report.json"
    )

    migration = load_report(
        "catalog_migration_final_report.json"
    )

    backup = load_report(
        "catalog_backup_report.json"
    )

    restore = load_report(
        "catalog_restore_report.json"
    )

    assert deployment["status"] == "PASS"

    assert migration["status"] == "PASS"

    assert backup["status"] == "PASS"

    assert restore["status"] == "PASS"

    assert migration[
        "compose_recreation_verified"
    ] is True

    assert migration[
        "metadata_mismatches"
    ] == 0

    assert migration[
        "row_count_mismatches"
    ] == 0

    backup_path = ROOT / backup["backup_path"]

    digest = hashlib.sha256(
        backup_path.read_bytes()
    ).hexdigest()

    assert digest == backup["backup_sha256"]

    assert digest == restore["backup_sha256"]

    assert restore["restore_verified"] is True

    assert restore[
        "test_volume_persistence_verified"
    ] is True

    return {
        "status": "NORMAL",
        "backup_integrity": "PASS",
        "restore_verified": True,
        "catalog_persistence": "PASS",
        "scope": "HISTORICAL_EVIDENCE"
    }


def check_dag_status():

    states = get_pause_states()

    return {
        "status": (
            "NORMAL"
            if states == EXPECTED_DAGS
            else "WARNING"
        ),
        "dag_pause_states": states
    }


def aggregate(rows):

    if not rows:

        return "CRITICAL"

    return max(
        (
            row["status"]
            for row in rows
        ),
        key=lambda value: SEVERITY[value]
    )


def collect(full=False):

    started = time.monotonic()

    rows = []

    if full:

        for component, filename, report_name in (
            SECURITY_TESTS
        ):

            rows.append(
                run_security_test(
                    component,
                    filename,
                    report_name
                )
            )

    else:

        for component, _, report_name in (
            SECURITY_TESTS
        ):

            def check(name=report_name):

                report = load_report(name)

                assert report["status"] == "PASS"

                return {
                    "status": "NORMAL",
                    "scope": "SAVED_EVIDENCE",
                    "evidence_checked_at":
                        report.get("checked_at")
                }

            rows.append(
                evaluate_component(
                    component,
                    check
                )
            )

    live_checks = [
        ("RESOURCE", check_resource_status),
        ("SERVICE_HEALTH", check_service_status),
        ("CATALOG_RECOVERY", check_catalog_evidence),
        ("AIRFLOW_DAGS", check_dag_status)
    ]

    for component, check in live_checks:

        rows.append(
            evaluate_component(
                component,
                check
            )
        )

    return {
        "status": aggregate(rows),
        "mode": "FULL" if full else "QUICK",
        "component_count": len(rows),
        "normal_count": sum(
            row["status"] == "NORMAL"
            for row in rows
        ),
        "warning_count": sum(
            row["status"] == "WARNING"
            for row in rows
        ),
        "critical_count": sum(
            row["status"] == "CRITICAL"
            for row in rows
        ),
        "components": rows,
        "automatic_recovery": False,
        "containers_restarted": 0,
        "duration_seconds": round(
            time.monotonic() - started,
            3
        ),
        "checked_at": timestamp()
    }


def main():

    parser = argparse.ArgumentParser(
        description="CultureFlow operations check"
    )

    parser.add_argument(
        "--full",
        action="store_true",
        help="Re-run security validation"
    )

    parser.add_argument(
        "--strict",
        action="store_true",
        help="Return nonzero on warning or critical"
    )

    args = parser.parse_args()

    report = collect(full=args.full)

    REPORT.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    save_json(REPORT, report)

    print("===== CULTUREFLOW OPERATIONS CHECK =====")

    print("MODE:", report["mode"])

    for row in report["components"]:

        print(
            f'{row["component"]:24}'
            f' | {row["status"]:10}'
            f' | {row.get("reason", "")}'
        )

    print("\n===== OPERATIONS SUMMARY =====")

    print("SYSTEM_STATUS:", report["status"])

    print("NORMAL:", report["normal_count"])

    print("WARNING:", report["warning_count"])

    print("CRITICAL:", report["critical_count"])

    print(
        "DURATION_SECONDS:",
        report["duration_seconds"]
    )

    print("REPORT:", REPORT)

    if args.strict:

        sys.exit(
            SEVERITY[report["status"]]
        )


if __name__ == "__main__":

    main()
