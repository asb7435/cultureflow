
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def validate_events(df):

    # 업무 키별 중복 건수 계산
    key_window = Window.partitionBy("event_key")

    df = df.withColumn(
        "_key_count",
        F.count("*").over(key_window)
    )

    # ERROR 규칙 정의
    error_rules = {

        "DQ001": F.col("event_key").isNull(),

        "DQ002": (
            F.col("event_key").isNotNull()
            & (F.col("_key_count") > 1)
        ),

        "DQ003": F.col("title").isNull(),

        "DQ004": F.col("start_date").isNull(),

        "DQ005": F.col("end_date").isNull(),

        "DQ006": (
            F.col("end_date") < F.col("start_date")
        ),

        "DQ013": (
            (F.col("min_price") < 0)
            | (F.col("max_price") < 0)
            | (F.col("min_price") > F.col("max_price"))
            | (
                F.col("min_price").isNull()
                != F.col("max_price").isNull()
            )
        )
    }

    # WARNING 규칙 정의
    warning_rules = {

        "DQ007": F.col("district").isNull(),

        "DQ008": (
            F.col("latitude").isNull()
            | F.col("longitude").isNull()
        ),

        "DQ009": (
            ~F.col("latitude").between(-90, 90)
            | ~F.col("longitude").between(-180, 180)
        ),

        "DQ010": (
            F.col("price_parse_status") == "CONFLICT"
        ),

        "DQ011": (
            F.col("price_parse_status") == "UNPARSED"
        ),

        "DQ012": (
            F.col("price_parse_status") == "UNKNOWN"
        )
    }

    # 발생한 모든 규칙 ID를 배열로 저장
    for column_name, rules in [
        ("dq_errors", error_rules),
        ("dq_warnings", warning_rules)
    ]:

        df = df.withColumn(
            column_name,
            F.array(*[
                F.when(condition, F.lit(rule_id))
                for rule_id, condition in rules.items()
            ])
        )

        df = df.withColumn(
            column_name,
            F.filter(
                F.col(column_name),
                lambda x: x.isNotNull()
            )
        )

    # 최종 품질 상태 결정
    df = df.withColumn(
        "dq_status",
        F.when(
            F.size("dq_errors") > 0,
            F.lit("ERROR")
        ).when(
            F.size("dq_warnings") > 0,
            F.lit("WARNING")
        ).otherwise(
            F.lit("PASS")
        )
    )

    return df.drop("_key_count")

