from collections import defaultdict

from src.common.s3_client import get_s3_client


def main():

    s3 = get_s3_client()

    bucket = "warehouse"

    paginator = s3.get_paginator("list_objects_v2")

    stats = defaultdict(
        lambda: {"count": 0, "bytes": 0}
    )

    print("===== Iceberg 저장 파일 =====")

    for page in paginator.paginate(Bucket=bucket):

        for obj in page.get("Contents", []):

            key = obj["Key"]
            size = obj["Size"]

            if key.endswith(".parquet"):
                file_type = "PARQUET"
            elif key.endswith(".avro"):
                file_type = "AVRO"
            elif key.endswith(".json"):
                file_type = "JSON"
            else:
                file_type = "OTHER"

            stats[file_type]["count"] += 1
            stats[file_type]["bytes"] += size

            print(f"{size:>12,} bytes  {key}")

    print("\n===== 파일 유형별 저장 통계 =====")

    for file_type, values in sorted(stats.items()):

        print(
            f"{file_type:10} "
            f"파일: {values['count']:4}개 | "
            f"용량: {values['bytes'] / 1024 / 1024:.4f} MiB"
        )


if __name__ == "__main__":
    main()