"""
CultureFlow Spark Runner V2.1

V2 HTTP API compatibility.
Batch and CDC job support.
"""

import spark_runner_v2 as base


STREAMING = "/opt/cultureflow/src/streaming"

PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2",
    "org.apache.iceberg:iceberg-aws-bundle:1.9.2",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
])

BATCH_BUILD_COMMAND = base.build_command

BATCH_JOBS = set(base.ALLOWED_JOBS)

CDC_JOBS = {
    "kafka_to_bronze": {
        "script": "kafka_to_bronze.py",
        "dependencies": [],
        "args": ["--mode", "available-now"]
    },
    "bronze_to_silver_cdc": {
        "script": "bronze_to_silver_cdc.py",
        "dependencies": [
            "cdc_types.py",
            "cdc_parser.py"
        ],
        "args": []
    },
    "silver_cdc_current_state": {
        "script": "silver_cdc_current_state.py",
        "dependencies": [
            "cdc_types.py",
            "cdc_parser.py"
        ],
        "args": []
    },
    "build_event_engagement": {
        "script": "build_event_engagement.py",
        "dependencies": [],
        "args": []
    },
    "build_user_preferences": {
        "script": "build_user_preferences.py",
        "dependencies": [
            "build_event_engagement.py"
        ],
        "args": []
    },
    "build_daily_user_activity": {
        "script": "build_daily_user_activity.py",
        "dependencies": [
            "build_event_engagement.py"
        ],
        "args": []
    }
}


def build_command(
    job_name,
    run_id,
    pipeline_run_id
):

    if job_name in BATCH_JOBS:

        return BATCH_BUILD_COMMAND(
            job_name,
            run_id,
            pipeline_run_id
        )

    job = CDC_JOBS[job_name]

    command = [
        base.SPARK_SUBMIT,
        "--properties-file",
        base.SPARK_CONFIG,
        "--packages",
        PACKAGES,
        "--driver-memory",
        "1536m"
    ]

    if job["dependencies"]:

        command.extend([
            "--py-files",

            ",".join(
                f"{STREAMING}/{name}"
                for name in job["dependencies"]
            )
        ])

    command.extend([
        f"{STREAMING}/{job['script']}",
        *job["args"]
    ])

    return command


def configure():

    base.ALLOWED_JOBS.update(CDC_JOBS)

    base.build_command = build_command


def main():

    configure()

    print(
        "[READY] Spark Runner V2.1 "
        "(API compatibility 2.0)",
        flush=True
    )

    print(
        "BATCH_JOBS:", sorted(BATCH_JOBS),
        flush=True
    )

    print(
        "CDC_JOBS:", sorted(CDC_JOBS),
        flush=True
    )

    base.main()


if __name__ == "__main__":
    main()
