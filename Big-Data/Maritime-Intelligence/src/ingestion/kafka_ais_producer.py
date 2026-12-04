import json
from datetime import datetime
from pyspark.sql import SparkSession
from kafka import KafkaProducer

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "ais_vessel_tracking"
PARQUET_PATH = "data/processed/ais_parquet"
TEST_RECORD_LIMIT = 100

spark = None
producer = None

try:
    print("Starting AIS Kafka Producer...")

    spark = (
        SparkSession.builder
        .appName("AIS_Kafka_Producer")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(PARQUET_PATH)

    print("AIS Parquet dataset loaded successfully.")

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda value: json.dumps(
            value, allow_nan=False
        ).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
        acks="all",
        retries=5
    )

    records = df.limit(TEST_RECORD_LIMIT).toLocalIterator()
    sent_count = 0

    for row in records:
        record = row.asDict(recursive=True)

        for key, value in record.items():
            if isinstance(value, datetime):
                record[key] = value.isoformat(sep=" ")

        future = producer.send(
            KAFKA_TOPIC,
            key=record["MMSI"],
            value=record
        )

        metadata = future.get(timeout=30)
        sent_count += 1

        if sent_count % 20 == 0:
            print(
                "Sent:", sent_count,
                "| Partition:", metadata.partition,
                "| Offset:", metadata.offset
            )

    producer.flush()

    print("\n========== KAFKA PRODUCER SUMMARY ==========")
    print("Topic:", KAFKA_TOPIC)
    print("Records sent:", sent_count)
    print("Status: SUCCESS")

except Exception as error:
    print("KAFKA PRODUCER ERROR:", str(error))
    raise

finally:
    if producer is not None:
        producer.close()

    if spark is not None:
        spark.stop()
