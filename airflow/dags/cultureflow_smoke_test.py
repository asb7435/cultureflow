import json

from datetime import datetime, timezone, timedelta
from urllib.request import urlopen

import pendulum

from airflow.sdk import dag, task, get_current_context


KST = timezone(timedelta(hours=9))


@dag(
    dag_id="cultureflow_smoke_test",
    description="CultureFlow infrastructure smoke test",
    start_date=pendulum.datetime(
        2026, 11, 28,
        tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "cultureflow",
        "retries": 0
    },
    tags=[
        "cultureflow",
        "smoke-test",
        "infrastructure"
    ]
)
def cultureflow_smoke_test():

    # ======================================
    # TASK 01. 배치 초기화
    # ======================================

    @task
    def initialize_batch():

        context = get_current_context()

        now = datetime.now(timezone.utc)

        run_id = now.strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        pipeline_run_id = context["run_id"]

        as_of_date = (
            now.astimezone(KST)
            .date()
            .isoformat()
        )

        result = {
            "run_id": run_id,
            "pipeline_run_id": pipeline_run_id,
            "as_of_date": as_of_date
        }

        print("\n===== 배치 초기화 =====")

        print(json.dumps(
            result,
            ensure_ascii=False,
            indent=2
        ))

        return result


    # ======================================
    # TASK 02. 인프라 연결 검사
    # ======================================

    @task
    def check_infrastructure(batch):

        endpoints = {
            "minio": (
                "http://minio:9000/minio/health/live"
            ),
            "iceberg_rest": (
                "http://iceberg-rest:8181/v1/config"
            ),
            "trino": (
                "http://trino:8080/v1/info"
            )
        }

        results = {}

        print("\n===== 인프라 연결 검사 =====")

        for name, url in endpoints.items():

            try:

                with urlopen(
                    url,
                    timeout=10
                ) as response:

                    status_code = response.status

                if status_code != 200:

                    raise RuntimeError(
                        f"HTTP {status_code}"
                    )

                results[name] = {
                    "status": "SUCCESS",
                    "http_status": status_code
                }

                print(
                    f"[PASS] {name}: "
                    f"HTTP {status_code}"
                )

            except Exception as error:

                print(
                    f"[FAIL] {name}: "
                    f"{type(error).__name__}"
                )

                raise RuntimeError(
                    f"{name} 연결 실패"
                ) from error

        return {
            **batch,
            "infrastructure": results
        }


    # ======================================
    # TASK 03. 최종 검증
    # ======================================

    @task
    def validate_result(result):

        required_services = {
            "minio",
            "iceberg_rest",
            "trino"
        }

        infrastructure = result[
            "infrastructure"
        ]

        if set(infrastructure) != required_services:

            raise RuntimeError(
                "인프라 검증 대상 불일치"
            )

        for name, check in infrastructure.items():

            if check["status"] != "SUCCESS":

                raise RuntimeError(
                    f"{name} 검증 실패"
                )

        for key in [
            "run_id",
            "pipeline_run_id",
            "as_of_date"
        ]:

            if not result.get(key):

                raise RuntimeError(
                    f"배치 메타데이터 누락: {key}"
                )

        print("\n===== 최종 검증 결과 =====")

        print(json.dumps(
            result,
            ensure_ascii=False,
            indent=2
        ))

        print(
            "[SUCCESS] CultureFlow "
            "Smoke Test 완료"
        )

        return {
            **result,
            "status": "SUCCESS"
        }


    # ======================================
    # Task 의존성 및 XCom 연결
    # ======================================

    batch = initialize_batch()

    checked = check_infrastructure(batch)

    validate_result(checked)


cultureflow_smoke_test()
