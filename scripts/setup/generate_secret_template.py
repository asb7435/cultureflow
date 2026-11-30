import os
import secrets
import argparse

from pathlib import Path
from cryptography.fernet import Fernet

ROOT = Path(__file__).resolve().parents[2]

TEMPLATE = ROOT / ".env.example"

SECRET_KEYS = {
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_SECRET",
    "AIRFLOW_JWT_SECRET",
    "CDC_MYSQL_ROOT_PASSWORD",
    "CDC_MYSQL_APP_PASSWORD",
    "CDC_MYSQL_DEBEZIUM_PASSWORD"
}


def generate_secrets():

    values = {
        "MINIO_ROOT_USER":
            "cultureflow_" + secrets.token_hex(6),

        "AIRFLOW_FERNET_KEY":
            Fernet.generate_key().decode("ascii")
    }

    for key in SECRET_KEYS - set(values):

        values[key] = secrets.token_hex(24)

    assert len(set(values.values())) == len(values)

    return values


def generate_environment(destination):

    destination = Path(destination).resolve()

    assert TEMPLATE.is_file()

    if destination.exists():

        raise FileExistsError(
            "Destination already exists"
        )

    values = generate_secrets()

    lines = TEMPLATE.read_text(
        encoding="utf-8"
    ).splitlines()

    output = []

    replaced = set()

    for line in lines:

        if (
            line.lstrip().startswith("#")
            or "=" not in line
        ):
            output.append(line)
            continue

        key, _, value = line.partition("=")

        if key in values:

            value = values[key]

            replaced.add(key)

        output.append(
            f"{key}={value}"
        )

    assert replaced == SECRET_KEYS

    # Exclusive creation prevents overwriting
    # existing configuration files.

    descriptor = os.open(
        destination,
        os.O_WRONLY
        | os.O_CREAT
        | os.O_EXCL,
        0o600
    )

    with os.fdopen(
        descriptor,
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "\n".join(output) + "\n"
        )

    return {
        "generated_secrets": len(replaced),
        "manual_configuration": [
            "SEOUL_API_KEY"
        ]
    }


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Generate configuration for a new installation"
        )
    )

    parser.add_argument(
        "--output",
        required=True
    )

    args = parser.parse_args()

    result = generate_environment(
        args.output
    )

    print(
        "GENERATED_SECRETS:",
        result["generated_secrets"]
    )

    print(
        "MANUAL_CONFIGURATION:",
        ", ".join(
            result["manual_configuration"]
        )
    )

    print(
        "[SUCCESS] New environment generated"
    )


if __name__ == "__main__":
    main()
