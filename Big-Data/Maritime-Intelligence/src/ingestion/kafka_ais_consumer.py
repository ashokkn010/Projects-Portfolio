import json
import time
from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "ais_vessel_tracking"
KAFKA_GROUP = "ais_mongodb_test_group"
MAX_MESSAGES = 100

consumer = None

try:
    print("Starting AIS Kafka Consumer...")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_SERVER],
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=5000
    )

    print("Connected to Kafka successfully.")
    print("Reading AIS messages...")

    received_count = 0

    for message in consumer:
        record = message.value
        received_count += 1

        if received_count <= 5:
            print("\n========== AIS MESSAGE", received_count, "==========")
            print("MMSI:", record.get("MMSI"))
            print("Vessel Name:", record.get("VesselName"))
            print("Latitude:", record.get("LAT"))
            print("Longitude:", record.get("LON"))
            print("Speed:", record.get("SOG"))
            print("Timestamp:", record.get("BaseDateTime"))
            print("Partition:", message.partition)
            print("Offset:", message.offset)

        if received_count >= MAX_MESSAGES:
            break

    print("\n========== KAFKA CONSUMER SUMMARY ==========")
    print("Topic:", KAFKA_TOPIC)
    print("Messages received:", received_count)

    if received_count == MAX_MESSAGES:
        print("Status: SUCCESS")
    else:
        print("Status: INCOMPLETE")

except Exception as error:
    print("\nKAFKA CONSUMER ERROR:", str(error))
    raise

finally:
    if consumer is not None:
        consumer.close()
