#!/usr/bin/env bash

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT"

PROJECT="cultureflow"

COMPOSE_FILES=(
    docker-compose.yml
    docker-compose.airflow.yml
    docker-compose.runner.yml
    docker-compose.ingestion.yml
    docker-compose.cdc.yml
    docker-compose.rag.yml
    docker-compose.auth.yml
    docker-compose.vector.yml
    docker-compose.culturelink.yml
)

COMPOSE=(
    docker compose
    --project-name "$PROJECT"
)

for file in "${COMPOSE_FILES[@]}"; do

    if [[ ! -f "$ROOT/$file" ]]; then
        echo "[ERROR] Missing Compose file: $file" >&2
        exit 1
    fi

    COMPOSE+=(-f "$ROOT/$file")

done

compose() {
    "${COMPOSE[@]}" "$@"
}

show_help() {

    cat <<'HELP'
CultureFlow Management CLI v1.1

Usage:
  ./scripts/cultureflow.sh COMMAND

Commands:
  status           Show all container states
  services         List Compose services
  validate         Validate Compose configuration
  resources        Show resource consumption
  health           Check container health
  logs SERVICE     Show recent service logs
  volumes          List project volumes
  network          Inspect project network
  help             Show this help

Safety:
  This CLI does not expose down, rm, prune,
  restart or volume deletion commands.
HELP

}

validate_service() {

    local service="$1"

    if ! compose config --services \
        | grep -Fxq -- "$service"; then

        echo "[ERROR] Unknown service: $service" >&2
        exit 2

    fi

}

show_resources() {

    local -a ids

    mapfile -t ids < <(
        docker ps \
            --filter "label=com.docker.compose.project=$PROJECT" \
            --quiet
    )

    if [[ "${#ids[@]}" -eq 0 ]]; then
        echo "[ERROR] No running containers"
        return 1
    fi

    docker stats \
        --no-stream \
        --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}' \
        "${ids[@]}"

}

show_health() {

    python - <<'PY'
import json
import subprocess
import sys

project = "cultureflow"

ids = subprocess.check_output(
    [
        "docker", "ps", "-aq",
        "--filter",
        f"label=com.docker.compose.project={project}"
    ],
    text=True
).split()

if not ids:
    raise SystemExit("NO_PROJECT_CONTAINERS")

containers = json.loads(
    subprocess.check_output(
        ["docker", "inspect", *ids],
        text=True
    )
)

failed = []
running = 0
completed = 0
without_healthcheck = 0

for item in sorted(
    containers,
    key=lambda row: row["Name"]
):
    name = item["Name"].lstrip("/")
    state = item["State"]

    status = state["Status"]

    health = state.get(
        "Health", {}
    ).get(
        "Status",
        "not_configured"
    )

    if (
        name == "cultureflow-airflow-init"
        and status == "exited"
        and state["ExitCode"] == 0
    ):
        completed += 1
        verdict = "COMPLETED"

    elif status != "running":
        failed.append(name)
        verdict = "FAIL"

    elif health == "unhealthy":
        failed.append(name)
        verdict = "FAIL"

    elif health == "starting":
        failed.append(name)
        verdict = "NOT_READY"

    elif health == "not_configured":
        running += 1
        without_healthcheck += 1
        verdict = "RUNNING_UNVERIFIED"

    else:
        running += 1
        verdict = "HEALTHY"

    print(
        f"{name:38}"
        f" | STATE={status:10}"
        f" | HEALTH={health:15}"
        f" | RESULT={verdict}"
    )

print()
print("TOTAL_CONTAINERS:", len(containers))
print("RUNNING:", running)
print("COMPLETED_INIT:", completed)
print("WITHOUT_HEALTHCHECK:", without_healthcheck)
print("FAILED_OR_NOT_READY:", len(failed))

if failed:
    print("FAILED_CONTAINERS:", failed)
    sys.exit(1)
PY

}

command="${1:-help}"

case "$command" in

    help|-h|--help)
        show_help
        ;;

    status)
        compose ps -a
        ;;

    services)
        compose config --services
        ;;

    validate)
        compose config --quiet
        echo "[PASS] Combined Compose configuration"
        echo "COMPOSE_FILES: ${#COMPOSE_FILES[@]}"
        ;;

    resources)
        show_resources
        ;;

    health)
        show_health
        ;;

    logs)
        if [[ "$#" -ne 2 ]]; then
            echo "Usage: $0 logs SERVICE" >&2
            exit 2
        fi

        validate_service "$2"

        compose logs \
            --no-color \
            --tail 100 \
            "$2"
        ;;

    volumes)
        docker volume ls \
            --filter "label=com.docker.compose.project=$PROJECT"
        ;;

    network)
        docker network inspect \
            cultureflow_cultureflow-network \
            --format 'NAME={{.Name}} DRIVER={{.Driver}} CONTAINERS={{len .Containers}}'
        ;;

    *)
        echo "[ERROR] Unsupported command: $command" >&2
        exit 2
        ;;

esac
