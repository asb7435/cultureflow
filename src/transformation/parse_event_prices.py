
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType
)

from price_parser import parse_price

from standardize_seoul import (
    read_events,
    standardize_events
)


# UDF 반환 데이터 구조
PRICE_SCHEMA = StructType([
    StructField("min_price", LongType(), True),
    StructField("max_price", LongType(), True),
    StructField("price_parse_status", StringType(), False)
])


def enrich_prices(df):

    parse_price_udf = F.udf(
        parse_price,
        PRICE_SCHEMA
    )

    df = df.withColumn(
        "price_info",
        parse_price_udf(
            F.col("fee_text"),
            F.col("is_free")
        )
    )

    return (
        df.withColumn(
            "min_price",
            F.col("price_info.min_price")
        )
        .withColumn(
            "max_price",
            F.col("price_info.max_price")
        )
        .withColumn(
            "price_parse_status",
            F.col("price_info.price_parse_status")
        )
        .drop("price_info")
    )


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlow-Price-Parsing")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        raw_df = read_events(spark)

        standard_df = standardize_events(raw_df)

        parsed_df = enrich_prices(standard_df).cache()

        total_count = parsed_df.count()

        print("\n===== 전체 요금 파싱 결과 =====")

        print("전체 건수:", total_count)

        (
            parsed_df
            .groupBy("price_parse_status")
            .agg(
                F.count("*").alias("count")
            )
            .withColumn(
                "rate",
                F.round(
                    F.col("count") / total_count * 100,
                    2
                )
            )
            .orderBy(F.desc("count"))
            .show()
        )

        print("\n===== 무료 여부별 파싱 결과 =====")

        (
            parsed_df
            .groupBy(
                "is_free",
                "price_parse_status"
            )
            .count()
            .orderBy(
                "is_free",
                "price_parse_status"
            )
            .show(30, truncate=False)
        )

        print("\n===== 파싱 성공 샘플 =====")

        (
            parsed_df
            .filter(
                F.col("price_parse_status") == "SUCCESS"
            )
            .select(
                "fee_text",
                "min_price",
                "max_price"
            )
            .show(20, truncate=False)
        )

        print("\n===== 파싱 실패 상위 유형 =====")

        (
            parsed_df
            .filter(
                F.col("price_parse_status") == "UNPARSED"
            )
            .groupBy("fee_text")
            .count()
            .orderBy(F.desc("count"))
            .show(30, truncate=False)
        )

        print("\n===== 무료 여부 충돌 데이터 =====")

        (
            parsed_df
            .filter(
                F.col("price_parse_status") == "CONFLICT"
            )
            .select(
                "event_key",
                "title",
                "is_free",
                "fee_text"
            )
            .show(20, truncate=False)
        )

        parsed_df.unpersist()

        print("[SUCCESS] 요금 파싱 분석 완료")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
