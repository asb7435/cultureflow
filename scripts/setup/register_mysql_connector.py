import json
import os
import re
import time

from pathlib import Path

import requests

from dotenv import load_dotenv


load_dotenv()

BASE_URL = "http://localhost:18083"

CONNECTOR_NAME = "cultureflow-mysql-cdc"

CONFIG_PATH = Path(
    "config/debezium/mysql_connector.json"
)

password = os.environ.get(
    "CDC_MYSQL_DEBEZIUM_PASSWORD", ""
)

if not re.fullmatch(
    r"[0-9a-f]{48}",
    password
):
    raise RuntimeError(
        "CDC password configuration error"
    )


def request(method, path, **kwargs):

    response = requests.request(
        method,
        BASE_URL + path,
        timeout=30,
        **kwargs
    )

    return response


def redact(text):

    return str(text).replace(
        password,
        "[REDACTED]"
    )


def require_success(response):

    if not response.ok:

        print(
            redact(response.text)
        )

        raise RuntimeError(
            f"Connect HTTP error: "
            f"{response.status_code}"
        )

    return response


def main():

    config = json.loads(
        CONFIG_PATH.read_text(
            encoding="utf-8"
        )
    )

    config["database.password"] = password
    config["name"] = CONNECTOR_NAME

    # 1. Kafka Connect 상태 확인

    response = require_success(
        request("GET", "/")
    )

    print(
        "[PASS] Kafka Connect version:",
        response.json().get("version")
    )

    # 2. MySQL Connector Plugin 확인

    plugins = require_success(
        request(
            "GET",
            "/connector-plugins"
        )
    ).json()

    plugin_names = {
        item["class"]
        for item in plugins
    }

    connector_class = config[
        "connector.class"
    ]

    if connector_class not in plugin_names:

        raise RuntimeError(
            "MySQL Connector plugin not found"
        )

    print("[PASS] MySQL Connector plugin")

    # 3. Connector 설정 사전 검증

    validation = require_success(
        request(
            "PUT",
            f"/connector-plugins/"
            f"{connector_class}/config/validate",
            json=config
        )
    ).json()

    error_count = validation.get(
        "error_count", -1
    )

    print(
        "CONFIG_ERROR_COUNT:",
        error_count
    )

    if error_count != 0:

        for item in validation.get(
            "configs", []
        ):

            value = item.get(
                "value", {}
            )

            if value.get("errors"):

                print(
                    redact({
                        "name": value.get("name"),
                        "errors": value["errors"]
                    })
                )

        raise RuntimeError(
            "Connector validation failed"
        )

    print("[PASS] Connector configuration")

    # 4. 기존 Connector 확인

    existing = require_success(
        request(
            "GET",
            "/connectors"
        )
    ).json()

    if CONNECTOR_NAME in existing:

        current = require_success(
            request(
                "GET",
                f"/connectors/{CONNECTOR_NAME}/config"
            )
        ).json()

        differences = [
            key
            for key, value in config.items()
            if key != "database.password"
            and current.get(key) != value
        ]

        if differences:

            raise RuntimeError(
                "Existing connector config mismatch: "
                + ", ".join(differences)
            )

        print(
            "[SKIP] Connector already registered"
        )

        print(
            "[INFO] Existing password not compared"
        )

    else:

        response = request(
            "POST",
            "/connectors",
            json={
                "name": CONNECTOR_NAME,
                "config": config
            }
        )

        require_success(response)

        print("[PASS] Connector registered")

    # 5. Connector 및 Task 상태 검증

    for attempt in range(60):

        response = request(
            "GET",
            f"/connectors/{CONNECTOR_NAME}/status"
        )

        if response.status_code == 404:

            time.sleep(2)
            continue

        status = require_success(
            response
        ).json()

        connector_state = status.get(
            "connector", {}
        ).get("state")

        tasks = status.get("tasks", [])

        task_states = [
            item.get("state")
            for item in tasks
        ]

        print(
            f"[STATUS] attempt={attempt + 1}",
            f"connector={connector_state}",
            f"tasks={task_states}"
        )

        if (
            connector_state == "FAILED"
            or "FAILED" in task_states
        ):

            print(
                redact(
                    json.dumps(
                        status,
                        ensure_ascii=False,
                        indent=2
                    )
                )
            )

            raise RuntimeError(
                "Connector execution failed"
            )

        if (
            connector_state == "RUNNING"
            and len(tasks) == 1
            and task_states == ["RUNNING"]
        ):

            print(
                "[PASS] Connector RUNNING"
            )

            print(
                "[PASS] Connector task RUNNING"
            )

            print(
                "[SUCCESS] Debezium connector registration"
            )

            return

        time.sleep(2)

    raise TimeoutError(
        "Connector startup timeout"
    )


if __name__ == "__main__":

    main()
