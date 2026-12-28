"""Verify Spark can read a Kafka topic, and print how many messages it holds."""

import os
import sys

from pyspark.sql import SparkSession


def main():
    topic = sys.argv[1] if len(sys.argv) > 1 else "card.transactions"
    spark = SparkSession.builder.appName("minibank-kafka-smoke").getOrCreate()
    try:
        count = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .count()
        )
        if count == 0:
            raise RuntimeError(f"Topic {topic} is empty")
        print(f"Kafka smoke passed: read {count} messages from {topic}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
