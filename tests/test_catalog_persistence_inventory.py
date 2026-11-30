import os
import sys
import json
import re
import subprocess
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.parse import quote

import requests
import boto3

from botocore.config import Config
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env")

sys.path.insert(0, str(ROOT / "src/rag"))

from feature_repository import FeatureRepository


CATALOG_CONTAINER = "cultureflow-iceberg-rest"

CATALOG_URL = "http://127.0.0.1:18181"

REPORT_PATH = (
    ROOT
    / "docs/profiling/catalog_persistence_inventory.json"
)

FEATURES = FeatureRepository()

SESSION = requests.Session()

SESSION.trust_env = False


def inspect_container(name):

    result = subprocess.check_output(
        ["docker", "inspect", name],
        text=True
    )

    return json.loads(result)[0]


def sanitize_mounts(info):

    return [
        {
            "type": mount.get("Type"),
            "name": mount.get("Name"),
            "destination": mount.get("Destination"),
            "read_write": mount.get("RW")
        }
        for mount in info.get("Mounts", [])
    ]


def catalog_settings(info):

    settings = {}

    for entry in info["Config"].get("Env", []):

        key, _, value = entry.partition("=")

        if key.startswith("CATALOG_"):
            settings[key] = value

    return settings


def classify_catalog(settings):

    uri = settings.get("CATALOG_URI", "")

    implementation = settings.get(
        "CATALOG_CATALOG__IMPL",
        settings.get("CATALOG_IMPL", "")
    )

    if uri.startswith("jdbc:sqlite:"):

        path = uri[len("jdbc:sqlite:"):]

        if (
            path == ":memory:"
            or "mode=memory" in path
            or path.startswith("file::memory:")
        ):

            backend = "SQLITE_MEMORY"

        else:

            backend = "SQLITE_FILE"

    elif uri.startswith("jdbc:postgresql:"):

        backend = "POSTGRESQL"

    elif uri.startswith("jdbc:mysql:"):

        backend = "MYSQL"

    elif uri.startswith("jdbc:"):

        backend = "OTHER_JDBC"

    else:

        backend = "UNDETERMINED"

    return {
        "backend": backend,
        "implementation": (
            implementation
            if re.fullmatch(
                r"[A-Za-z0-9_.$]+",
                implementation
            )
            else "NOT_EXPLICIT"
        ),
        "uri_configured": bool(uri),
        "warehouse_configured": bool(
            settings.get("CATALOG_WAREHOUSE")
        )
    }


def rest_get(path):

    response = SESSION.get(
        CATALOG_URL + path,
        timeout=20
    )

    response.raise_for_status()

    return response.json()


def list_namespaces():

    result = rest_get("/v1/namespaces")

    return result.get("namespaces", [])


def list_tables(namespace):

    encoded = quote(
        "\x1f".join(namespace),
        safe=""
    )

    result = rest_get(
        f"/v1/namespaces/{encoded}/tables"
    )

    return result.get("identifiers", [])


def create_s3_client():

    return boto3.client(
        "s3",
        endpoint_url="http://127.0.0.1:19000",
        aws_access_key_id=os.environ[
            "MINIO_ROOT_USER"
        ],
        aws_secret_access_key=os.environ[
            "MINIO_ROOT_PASSWORD"
        ],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=30
        )
    )


def validate_table_name(value):

    assert re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        value
    ), "INVALID_TABLE_IDENTIFIER"

    return value


def main():

    print("===== CATALOG PERSISTENCE INVENTORY =====")

    # TC01: 실행 중인 Catalog 확인

    info = inspect_container(
        CATALOG_CONTAINER
    )

    assert info["State"]["Running"]

    print("[PASS] TC01 Catalog container running")

    print("CATALOG_IMAGE:", info["Config"]["Image"])

    # TC02: 민감정보를 제외한 설정 분석

    settings = catalog_settings(info)

    backend = classify_catalog(settings)

    print("[PASS] TC02 Catalog configuration inspected")

    print(
        "CATALOG_CONFIGURATION_KEYS:",
        sorted(settings)
    )

    print(
        "CATALOG_BACKEND:",
        backend["backend"]
    )

    print(
        "CATALOG_IMPLEMENTATION:",
        backend["implementation"]
    )

    print(
        "CATALOG_URI_CONFIGURED:",
        backend["uri_configured"]
    )

    # TC03: Mount 구조 조사

    mounts = sanitize_mounts(info)

    print("[PASS] TC03 Catalog mount inspection")

    print(
        "CATALOG_MOUNTS:",
        json.dumps(
            mounts,
            ensure_ascii=False
        )
    )

    # TC04: REST Catalog 연결

    config = rest_get("/v1/config")

    assert isinstance(config, dict)

    print("[PASS] TC04 REST Catalog connection")

    print(
        "REST_CONFIG_KEYS:",
        sorted(config)
    )

    # TC05: Namespace 목록

    namespaces = list_namespaces()

    expected = {
        "bronze",
        "silver",
        "gold",
        "quality",
        "ops"
    }

    names = {
        ".".join(namespace)
        for namespace in namespaces
    }

    assert expected <= names, (
        expected - names
    )

    print("[PASS] TC05 Required namespaces")

    print("NAMESPACES:", sorted(names))

    # TC06: 등록된 전체 테이블 조사

    tables = []

    for namespace in namespaces:

        for item in list_tables(namespace):

            tables.append({
                "namespace": item["namespace"],
                "name": item["name"]
            })

    assert tables

    print("[PASS] TC06 Catalog table inventory")

    for item in tables:

        print(
            "TABLE:",
            ".".join(
                item["namespace"]
                + [item["name"]]
            )
        )

    print("CATALOG_TABLE_COUNT:", len(tables))

    # TC07: Trino에서 동일한 테이블 접근 검증

    accessible = []

    for item in tables:

        parts = [
            validate_table_name(part)
            for part in (
                item["namespace"]
                + [item["name"]]
            )
        ]

        identifier = ".".join(
            ["cultureflow"] + parts
        )

        FEATURES.execute(
            f"SELECT * FROM {identifier} LIMIT 0"
        )

        accessible.append(identifier)

    assert len(accessible) == len(tables)

    print("[PASS] TC07 Catalog table accessibility")

    print(
        "ACCESSIBLE_TABLES:",
        len(accessible)
    )

    # TC08: MinIO 영속 Volume 조사

    minio = inspect_container(
        "cultureflow-minio"
    )

    minio_mounts = sanitize_mounts(minio)

    persistent_minio = [
        mount
        for mount in minio_mounts
        if (
            mount["type"] == "volume"
            and mount["name"]
            == "cultureflow_minio_data"
        )
    ]

    assert persistent_minio

    print("[PASS] TC08 MinIO persistent volume")

    # TC09: Warehouse 실제 객체 확인

    s3 = create_s3_client()

    paginator = s3.get_paginator(
        "list_objects_v2"
    )

    object_count = 0
    metadata_count = 0
    parquet_count = 0
    avro_count = 0
    total_bytes = 0

    for page in paginator.paginate(
        Bucket="warehouse"
    ):

        for item in page.get(
            "Contents", []
        ):

            key = item["Key"]

            object_count += 1

            total_bytes += item["Size"]

            if key.endswith(".metadata.json"):
                metadata_count += 1

            elif key.endswith(".parquet"):
                parquet_count += 1

            elif key.endswith(".avro"):
                avro_count += 1

    assert metadata_count > 0

    assert parquet_count > 0

    assert avro_count > 0

    print("[PASS] TC09 Warehouse object inventory")

    print("WAREHOUSE_OBJECTS:", object_count)

    print("METADATA_JSON:", metadata_count)

    print("PARQUET_FILES:", parquet_count)

    print("AVRO_FILES:", avro_count)

    print("WAREHOUSE_BYTES:", total_bytes)

    # TC10: 핵심 테이블 Metadata 위치 확인

    required_tables = [
        ("silver", "events"),
        ("gold", "event_recommendation"),
        ("silver", "cdc_change_history"),
        ("gold", "user_preferences")
    ]

    metadata_locations = []

    for namespace, table in required_tables:

        result = rest_get(
            f"/v1/namespaces/{namespace}"
            f"/tables/{table}"
        )

        location = result.get(
            "metadata-location"
        )

        assert isinstance(location, str)

        assert location.startswith(
            "s3://warehouse/"
        ), "UNEXPECTED_METADATA_LOCATION"

        object_key = location[
            len("s3://warehouse/"):
        ]

        s3.head_object(
            Bucket="warehouse",
            Key=object_key
        )

        metadata_locations.append({
            "table": f"{namespace}.{table}",
            "metadata_location": location,
            "object_exists": True
        })

        print(
            "METADATA_LOCATION:",
            f"{namespace}.{table}",
            "| EXISTS: True"
        )

    print("[PASS] TC10 Metadata object existence")

    # 저장소 유형에 따른 위험도 평가
    # 컨테이너 재생성 실험은 수행하지 않는다.

    if backend["backend"] == "SQLITE_MEMORY":

        persistence_status = (
            "AT_RISK_IN_MEMORY_CATALOG"
        )

    elif backend["backend"] == "SQLITE_FILE":

        persistence_status = (
            "FILE_LOCATION_REQUIRES_VERIFICATION"
        )

    elif backend["backend"] in {
        "POSTGRESQL", "MYSQL"
    }:

        persistence_status = (
            "DATABASE_PERSISTENCE_REQUIRES_VERIFICATION"
        )

    else:

        persistence_status = (
            "BACKEND_REQUIRES_VERIFICATION"
        )

    report = {
        "task": "TASK-050-02",
        "status": "PASS",
        "scope": "READ_ONLY_INVENTORY",
        "catalog_image": info["Config"]["Image"],
        "catalog_backend": backend,
        "catalog_mounts": mounts,
        "catalog_persistence_status":
            persistence_status,
        "namespaces": sorted(names),
        "tables": tables,
        "accessible_tables": accessible,
        "warehouse": {
            "objects": object_count,
            "metadata_json": metadata_count,
            "parquet_files": parquet_count,
            "avro_files": avro_count,
            "total_bytes": total_bytes
        },
        "metadata_locations": metadata_locations,
        "minio_mounts": minio_mounts,
        "restart_test_performed": False,
        "recreate_test_performed": False,
        "checked_at": datetime.now(
            ZoneInfo("Asia/Seoul")
        ).isoformat()
    }

    REPORT_PATH.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print("\n===== CATALOG PERSISTENCE SUMMARY =====")

    print("TEST_CASES: 10")
    print("PASSED: 10")
    print("FAILED: 0")

    print(
        "CATALOG_BACKEND:",
        backend["backend"]
    )

    print(
        "CATALOG_MOUNT_COUNT:",
        len(mounts)
    )

    print(
        "CATALOG_PERSISTENCE_STATUS:",
        persistence_status
    )

    print("NAMESPACE_COUNT:", len(namespaces))
    print("TABLE_COUNT:", len(tables))
    print("ACCESSIBLE_TABLES:", len(accessible))
    print("WAREHOUSE_OBJECTS:", object_count)
    print("METADATA_JSON:", metadata_count)
    print("PARQUET_FILES:", parquet_count)
    print("AVRO_FILES:", avro_count)
    print("CATALOG_RESTARTED: 0")
    print("CONTAINERS_RECREATED: 0")
    print("VOLUMES_REMOVED: 0")
    print("REPORT:", REPORT_PATH)

    print("[SUCCESS] TASK-050-02 INVENTORY")


if __name__ == "__main__":

    main()
