import json
from kafka import KafkaConsumer
from pymongo import MongoClient, UpdateOne

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "ais_vessel_tracking"
KAFKA_GROUP = "ais_mongodb_storage_group"

MONGO_URI = "mongodb://127.0.0.1:27017/"
DATABASE_NAME = "maritime_intelligence"
COLLECTION_NAME = "ais_stream_messages"

MAX_MESSAGES = 100

consumer = None
mongo_client = None

try:
    print("Starting Kafka to MongoDB Integration...")

    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    mongo_client.admin.command("ping")

    database = mongo_client[DATABASE_NAME]
    collection = database[COLLECTION_NAME]

    print("MongoDB connected successfully.")
    print("Database:", DATABASE_NAME)
    print("Collection:", COLLECTION_NAME)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_SERVER],
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        consumer_timeout_ms=10000
    )

    print("Kafka Consumer connected successfully.")

    operations = []
    received_count = 0

    for message in consumer:
        document = message.value.copy()

        document["kafka_metadata"] = {
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset
        }

        document_id = (
            str(message.partition) + "_" + str(message.offset)
        )

        operations.append(
            UpdateOne(
                {"_id": document_id},
                {"$set": document},
                upsert=True
            )
        )

        received_count += 1

        if received_count >= MAX_MESSAGES:
            break

    if operations:
        result = collection.bulk_write(
            operations,
            ordered=False
        )

        consumer.commit()

        print("\n========== INTEGRATION SUMMARY ==========")
        print("Kafka messages received:", received_count)
        print("MongoDB documents inserted:", result.upserted_count)
        print("MongoDB documents updated:", result.modified_count)
        print(
            "Total documents in collection:",
            collection.count_documents({})
        )
        print("Status: SUCCESS")

    else:
        print("\nNo new Kafka messages received.")
        print(
            "Existing MongoDB documents:",
            collection.count_documents({})
        )

except Exception as error:
    print("\nKAFKA TO MONGODB ERROR:")
    print(str(error))
    raise

finally:
    if consumer is not None:
        consumer.close()

    if mongo_client is not None:
        mongo_client.close()
