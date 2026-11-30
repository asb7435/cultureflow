import sys
import json
import time
import hashlib
import subprocess

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0, str(ROOT / "scripts/deployment")
)

import deploy_culturelink as deployment


REPORT_DIR = ROOT / "docs/profiling"

REPORT = REPORT_DIR / "ui_v2_deployment_report.json"

IMAGE = "cultureflow/culturelink:1.0.0"
CONTAINER = "cultureflow-culturelink"

URL = "http://127.0.0.1:18501"

FILES = deployment.FILES

MIB = 1024 ** 2


def timestamp():
    return datetime.now(
        ZoneInfo("Asia/Seoul")
    ).isoformat()


def command(*args, timeout=120):
    process = subprocess.run(
        [str(arg) for arg in args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=timeout
    )

    if process.returncode != 0:
        raise RuntimeError(
            f"COMMAND_FAILED_EXIT_{process.returncode}"
        )

    return process.stdout.strip()


def compose(*args, timeout=900, live=False):
    cmd = [
        "docker", "compose",
        "--project-name", "cultureflow"
    ]

    for filename in FILES:
        cmd.extend(["-f", str(filename)])

    cmd.extend(args)

    if live:
        subprocess.run(
            cmd,
            cwd=ROOT,
            timeout=timeout,
            check=True
        )
        return None

    return command(*cmd, timeout=timeout)


def read_report(name):
    return json.loads(
        (REPORT_DIR / name).read_text(
            encoding="utf-8"
        )
    )


def save_report(data):
    temporary = REPORT.with_suffix(
        ".json.tmp"
    )

    temporary.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
            default=str
        ),
        encoding="utf-8"
    )

    temporary.replace(REPORT)


def image_info(reference):
    return json.loads(
        command(
            "docker", "image", "inspect",
            reference
        )
    )[0]


def wait_ready(timeout=120):
    started = time.monotonic()

    session = requests.Session()
    session.trust_env = False

    try:
        while time.monotonic() - started < timeout:

            try:
                info = deployment.inspect_container(
                    CONTAINER
                )

                health = info["State"].get(
                    "Health", {}
                ).get("Status")

                if (
                    info["State"]["Running"]
                    and health == "healthy"
                ):
                    response = session.get(
                        URL + "/_stcore/health",
                        timeout=5,
                        allow_redirects=False
                    )

                    if (
                        response.status_code == 200
                        and response.text.strip().lower()
                        == "ok"
                    ):
                        return info

            except Exception:
                pass

            time.sleep(3)

    finally:
        session.close()

    raise TimeoutError(
        "CULTURELINK_READINESS_TIMEOUT"
    )


def verify_sources():
    files = [
        ROOT / "assets/style.css",
        ROOT / "src/rag/streamlit_app.py",
        ROOT / "src/rag/image_components.py"
    ]

    files.extend(
        sorted(
            (ROOT / "src/rag/ui").rglob("*.py")
        )
    )

    expected = {
        str(path.relative_to(ROOT)):
            hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
        for path in files
    }

    code = """
import json
import hashlib

from pathlib import Path

names = json.loads(
    __import__("sys").argv[1]
)

result = {
    name: hashlib.sha256(
        (Path("/app") / name).read_bytes()
    ).hexdigest()
    for name in names
}

print(json.dumps(result))
"""

    actual = json.loads(
        command(
            "docker", "exec",
            CONTAINER,
            "python", "-c", code,
            json.dumps(list(expected)),
            timeout=60
        )
    )

    assert actual == expected, (
        "DEPLOYED_UI_SOURCE_MISMATCH"
    )

    return expected


def verify_runtime(info):
    deployment.verify_runtime(info)

    assert info["State"]["Running"]
    assert not info["State"]["OOMKilled"]

    assert info["Config"]["User"] == (
        "10001:10001"
    )

    assert info["HostConfig"]["Memory"] == (
        512 * MIB
    )

    assert info["HostConfig"]["NanoCpus"] == (
        1_000_000_000
    )

    assert not info["HostConfig"]["Privileged"]

    bindings = info["HostConfig"][
        "PortBindings"
    ]

    assert bindings["8501/tcp"] == [
        {
            "HostIp": "127.0.0.1",
            "HostPort": "18501"
        }
    ]

    return True


def verify_other_containers(before, after):
    assert set(before) == set(after)
    assert len(after) == 19

    names = set(before) - {"culturelink"}

    changed = [
        name for name in names
        if before[name] != after[name]
    ]

    assert not changed, (
        "OTHER_CONTAINERS_CHANGED"
    )

    return len(names)


def main():
    started = time.monotonic()

    report = {
        "task": "TASK-054-01",
        "status": "RUNNING",
        "checks": {},
        "rollback_attempted": False,
        "rollback_succeeded": False,
        "browser_visual_verified": False,
        "mobile_browser_verified": False,
        "new_dag_runs_triggered": 0,
        "started_at": timestamp()
    }

    save_report(report)

    rollback_ready = False
    replacement_started = False
    old_image_id = None
    before = None

    try:
        ui = read_report(
            "ui_final_v2_report.json"
        )

        completion = read_report(
            "task052_completion_report.json"
        )

        previous = read_report(
            "container_e2e_final_report.json"
        )

        assert ui["status"] == (
            "PASS_WITH_LIMITATION"
        )

        assert ui["passed"] == 18
        assert ui["failed"] == 0

        assert ui[
            "host_ui_implementation_complete"
        ]

        assert completion[
            "functional_complete"
        ]

        report["checks"]["prerequisites"] = True

        print("[PASS] TC01 UI deployment prerequisites")

        before = deployment.inspect_runtime()

        old = deployment.inspect_container(
            CONTAINER
        )

        old_image_id = old["Image"]

        assert old["Id"] == (
            previous["container_id"]
        )

        assert old_image_id == (
            previous["image_id"]
        )

        assert len(before) == 19

        assert len(FILES) == 9

        assert set(
            compose(
                "config", "--services"
            ).splitlines()
        ) == set(before)

        report["old_container_id"] = old["Id"]
        report["old_image_id"] = old_image_id

        report["checks"]["inventory"] = True

        print("[PASS] TC02 Deployment inventory: 19 services")

        rollback_tag = (
            "cultureflow/culturelink:ui-rollback-"
            + old_image_id.split(":")[-1][:12]
        )

        command(
            "docker", "image", "tag",
            old_image_id,
            rollback_tag
        )

        assert image_info(
            rollback_tag
        )["Id"] == old_image_id

        rollback_ready = True

        report["rollback_image"] = rollback_tag

        report["checks"]["rollback_image"] = True

        save_report(report)

        print("[PASS] TC03 Rollback image preserved")
        print("ROLLBACK_IMAGE:", rollback_tag)

        print("\n===== BUILDING UI V2 IMAGE =====")

        build_started = time.monotonic()

        compose(
            "build", "culturelink",
            timeout=900,
            live=True
        )

        new_image = image_info(IMAGE)
        new_image_id = new_image["Id"]

        assert new_image_id != old_image_id

        assert before == deployment.inspect_runtime()

        report["new_image_id"] = new_image_id

        report["image_size_mib"] = round(
            new_image["Size"] / MIB, 2
        )

        report["build_seconds"] = round(
            time.monotonic() - build_started, 3
        )

        report["checks"]["image_build"] = True

        save_report(report)

        print("[PASS] TC04 New image built")
        print("IMAGE_ID:", new_image_id)
        print("IMAGE_SIZE_MIB:", report["image_size_mib"])
        print("BUILD_SECONDS:", report["build_seconds"])

        print("\n===== REPLACING CULTURELINK =====")

        replacement_started = True

        compose(
            "up", "-d",
            "--no-deps",
            "--no-build",
            "--pull", "never",
            "culturelink",
            live=True
        )

        info = wait_ready()

        assert info["Image"] == new_image_id
        assert info["Id"] != old["Id"]

        report["new_container_id"] = info["Id"]

        report["checks"]["container_replacement"] = True

        print("[PASS] TC05 CultureLink container replaced")
        print("[PASS] TC06 Streamlit HTTP readiness")

        report["checks"]["http_readiness"] = True

        deployment.verify_http()

        verify_runtime(info)

        report["checks"]["runtime_security"] = True

        print("[PASS] TC07 Runtime security preserved")

        sources = verify_sources()

        report["source_sha256"] = sources

        report["checks"]["source_reconciliation"] = True

        print(
            "[PASS] TC08 Deployed UI source reconciliation:",
            len(sources),
            "files"
        )

        backends = (
            deployment.verify_backend_connections()
        )

        assert set(backends) == {
            "mysql", "ollama", "qdrant", "trino"
        }

        assert all(
            value["status"] == "PASS"
            for value in backends.values()
        )

        report["checks"]["backend_connectivity"] = True

        print("[PASS] TC09 Backend connectivity: 4/4")

        after = deployment.inspect_runtime()

        preserved = verify_other_containers(
            before, after
        )

        report["checks"]["infrastructure_preserved"] = True

        print(
            "[PASS] TC10 Other containers preserved:",
            preserved
        )

        report.update({
            "status": "PASS_WITH_LIMITATION",
            "test_cases": 10,
            "passed": 10,
            "failed": 0,
            "runtime_services": len(after),
            "other_containers_preserved": preserved,
            "backend_connections": 4,
            "deployed_source_files": len(sources),
            "service_url": URL,
            "ui_version": "2.0",
            "rollback_image_preserved": True,
            "browser_visual_verified": False,
            "mobile_browser_verified": False,
            "authenticated_browser_verified": False,
            "duration_seconds": round(
                time.monotonic() - started, 3
            ),
            "checked_at": timestamp()
        })

        save_report(report)

        print("\n===== UI V2 DEPLOYMENT SUMMARY =====")
        print("STATUS: PASS_WITH_LIMITATION")
        print("DEPLOYMENT_CHECKS: 10/10")
        print("RUNTIME_SERVICES: 19")
        print("OTHER_CONTAINERS_PRESERVED: 18/18")
        print("BACKEND_CONNECTIONS: 4/4")
        print("DEPLOYED_SOURCE_FILES:", len(sources))
        print("UI_VERSION: 2.0")
        print("ROLLBACK_IMAGE:", rollback_tag)
        print("BROWSER_VISUAL_VERIFIED: False")
        print("SERVICE_URL:", URL)
        print("DURATION_SECONDS:", report["duration_seconds"])
        print("REPORT:", REPORT)
        print("[SUCCESS] TASK-054-01")
        print("NEXT_TASK: BROWSER UI VALIDATION")

    except BaseException as error:

        report["status"] = "REVIEW_REQUIRED"
        report["error_type"] = type(error).__name__

        print(
            "[FAIL] Deployment verification:",
            type(error).__name__
        )

        if rollback_ready:
            report["rollback_attempted"] = True
            save_report(report)

            print("===== ROLLBACK =====")

            try:
                command(
                    "docker", "image", "tag",
                    old_image_id,
                    IMAGE
                )

                if replacement_started:
                    compose(
                        "up", "-d",
                        "--no-deps",
                        "--no-build",
                        "--pull", "never",
                        "culturelink",
                        live=True
                    )

                    restored = wait_ready()

                    assert restored["Image"] == old_image_id

                    verify_other_containers(
                        before,
                        deployment.inspect_runtime()
                    )

                else:
                    restored = deployment.inspect_container(
                        CONTAINER
                    )

                    assert restored["Image"] == old_image_id

                    wait_ready()

                report["rollback_succeeded"] = True

                print("[PASS] Previous image restored")

            except BaseException as rollback_error:

                report["rollback_error_type"] = (
                    type(rollback_error).__name__
                )

                print(
                    "[FAIL] Rollback:",
                    type(rollback_error).__name__
                )

        report["checked_at"] = timestamp()

        save_report(report)

        print("REPORT:", REPORT)

        raise SystemExit(
            "UI_DEPLOYMENT_REVIEW_REQUIRED"
        ) from None


if __name__ == "__main__":
    main()
