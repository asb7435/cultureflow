import json
import tempfile

from collections import defaultdict
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TOPIC_PREFIX = "cultureflow.cultureflow_app."

TOPICS = [
    TOPIC_PREFIX + "users",
    TOPIC_PREFIX + "favorites",
    TOPIC_PREFIX + "user_events"
]

EXPECTED = {
    TOPIC_PREFIX + "users": (9, 2),
    TOPIC_PREFIX + "favorites": (4, 1),
    TOPIC_PREFIX + "user_events": (2, 0)
}


def main():

    spark = (
        SparkSession.builder
        .appName("CultureFlowKafkaSmokeTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("SPARK_VERSION:", spark.version)

    totals = defaultdict(
        lambda: {"messages": 0, "tombstones": 0}
    )

    processed_offsets = set()

    batch_count = 0

    query = None

    # ======================================
    # 1. Kafka Streaming Source
    # ======================================

    try:

        source = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                "kafka:9092"
            )
            .option(
                "subscribe",
                ",".join(TOPICS)
            )
            .option(
                "startingOffsets",
                "earliest"
            )
            .option(
                "failOnDataLoss",
                "true"
            )
            .load()
        )

        assert source.isStreaming

        print("[PASS] Kafka streaming source")

        # ==================================
        # 2. Kafka 메타데이터 추출
        # ==================================

        events = source.select(

            F.col("topic"),

            F.col("partition"),

            F.col("offset"),

            F.col("timestamp"),

            F.col("key")
            .cast("string")
            .alias("raw_key"),

            F.col("value")
            .cast("string")
            .alias("raw_value")

        )

        print("[PASS] Kafka metadata schema")

        # ==================================
        # 3. Micro-Batch 처리
        # ==================================

        def process_batch(batch_df, batch_id):

            nonlocal batch_count

            batch_count += 1

            rows = batch_df.collect()

            print(
                f"[BATCH] id={batch_id}",
                f"records={len(rows)}"
            )

            for row in rows:

                identity = (
                    row.topic,
                    row.partition,
                    row.offset
                )

                assert identity not in processed_offsets

                processed_offsets.add(identity)

                assert row.raw_key is not None

                key = json.loads(row.raw_key)

                assert "payload" in key

                totals[row.topic]["messages"] += 1

                if row.raw_value is None:

                    totals[row.topic]["tombstones"] += 1

                else:

                    value = json.loads(row.raw_value)

                    payload = value["payload"]

                    assert payload["op"] in [
                        "c", "u", "d", "r"
                    ]

                    assert payload["source"]["db"] == (
                        "cultureflow_app"
                    )

                    assert (
                        TOPIC_PREFIX
                        + payload["source"]["table"]
                    ) == row.topic

        # ==================================
        # 4. Streaming 실행
        # ==================================

        with tempfile.TemporaryDirectory(
            prefix="cultureflow-kafka-smoke-"
        ) as checkpoint:

            query = (
                events.writeStream
                .foreachBatch(process_batch)
                .option(
                    "checkpointLocation",
                    checkpoint
                )
                .trigger(availableNow=True)
                .start()
            )

            if not query.awaitTermination(180):

                query.stop()

                raise TimeoutError(
                    "Streaming smoke test timeout"
                )

            if query.exception() is not None:

                raise RuntimeError(
                    str(query.exception())
                )

        # ==================================
        # 5. 최종 결과 검증
        # ==================================

        print("\n===== KAFKA STREAM SUMMARY =====")

        assert batch_count >= 1

        assert set(totals) == set(TOPICS)

        for topic in TOPICS:

            actual = totals[topic]

            expected_count, expected_tombstones = (
                EXPECTED[topic]
            )

            print(
                topic,
                "messages=", actual["messages"],
                "tombstones=", actual["tombstones"]
            )

            assert actual["messages"] >= expected_count

            assert (
                actual["tombstones"]
                >= expected_tombstones
            )

            assert (
                actual["messages"]
                - actual["tombstones"]
                >= expected_count
                - expected_tombstones
            )

        total_messages = sum(
            item["messages"]
            for item in totals.values()
        )

        total_tombstones = sum(
            item["tombstones"]
            for item in totals.values()
        )

        assert total_messages == len(
            processed_offsets
        )

        print("TOTAL_MESSAGES:", total_messages)

        print("TOTAL_TOMBSTONES:", total_tombstones)

        print("MICRO_BATCH_COUNT:", batch_count)

        print("[PASS] All three Kafka topics")

        print("[PASS] CDC payload validation")

        print("[PASS] Unique topic-partition-offset")

        print("[SUCCESS] Spark Kafka streaming smoke test")

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()


if __name__ == "__main__":

    main()
