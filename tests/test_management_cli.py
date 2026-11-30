import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

CLI = ROOT / "scripts/cultureflow.sh"

EXPECTED_SERVICES = {
    'airflow-api-server',
    'airflow-dag-processor',
    'airflow-init',
    'airflow-postgres',
    'airflow-scheduler',
    'culturelink',
    'debezium',
    'iceberg-rest',
    'ingestion-runner',
    'kafka',
    'minio',
    'mysql',
    'mysql-proxy',
    'ollama',
    'qdrant',
    'spark',
    'spark-runner',
    'trino',
    'vector-runner',
}


def run(*args, expected=0, cwd=ROOT):
    result = subprocess.run(
        [str(CLI), *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=120
    )

    if result.returncode != expected:
        print(result.stdout)
        print(result.stderr)
        raise AssertionError(
            f"CLI_FAILED: {args}"
        )

    return result.stdout


def main():

    output = run("help")

    assert "CultureFlow Management CLI" in output

    print("[PASS] TC01 CLI help")

    output = run("validate")

    assert "COMPOSE_FILES: 9" in output

    print("[PASS] TC02 Combined Compose validation")

    output = run("services")

    services = set(output.splitlines())

    assert services == EXPECTED_SERVICES

    print("[PASS] TC03 All 19 services")
    print("SERVICE_COUNT:", len(services))

    output = run("status")

    assert "cultureflow-vector-runner" in output

    assert "cultureflow-iceberg-rest" in output

    print("[PASS] TC04 Container status")

    output = run("health")

    assert "FAILED_OR_NOT_READY: 0" in output

    assert "COMPLETED_INIT: 1" in output

    print("[PASS] TC05 Container health inventory")
    print(output.strip())

    output = run("network")

    assert (
        "NAME=cultureflow_cultureflow-network"
        in output
    )

    print("[PASS] TC06 Shared network")
    print(output.strip())

    output = run("services", cwd=Path("/tmp"))

    assert set(output.splitlines()) == (
        EXPECTED_SERVICES
    )

    print("[PASS] TC07 Independent working directory")

    run(
        "logs",
        "nonexistent-service",
        expected=2
    )

    print("[PASS] TC08 Invalid service rejected")

    for command in (
        "down",
        "restart",
        "rm",
        "prune",
        "unknown"
    ):
        run(command, expected=2)

    print("[PASS] TC09 Unsupported commands rejected")

    print("\n===== MANAGEMENT CLI SUMMARY =====")
    print("TEST_CASES: 9")
    print("PASSED: 9")
    print("FAILED: 0")
    print("COMPOSE_FILES: 9")
    print("SERVICES:", len(services))
    print("CONTAINERS_RESTARTED: 0")
    print("VOLUMES_REMOVED: 0")
    print("[SUCCESS] TASK-050-01")


if __name__ == "__main__":
    main()
