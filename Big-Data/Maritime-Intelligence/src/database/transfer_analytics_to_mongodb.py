
from pyspark.sql import SparkSession
from pymongo import MongoClient
from pymongo.errors import BulkWriteError
import math

PROJECT_PATH = r"C:\MaritimeIntelligence"

ANALYTICS_PATH = PROJECT_PATH + r"\data\processed\analytics"

MONGO_URI = "mongodb://127.0.0.1:27017/"
DATABASE_NAME = "maritime_intelligence"

DATASETS = [
    "ais_regional_activity",
    "busiest_ports",
    "country_activity_summary",
    "geographic_activity",
    "port_activity_summary",
    "port_global_region_summary",
    "port_local_region_summary",
    "port_type_summary",
    "route_regional_activity",
    "speed_distribution",
    "vessel_route_summary",
    "vessel_summary",
    "vessel_type_distribution"
]

BATCH_SIZE = 1000


def clean_value(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None

    if isinstance(value, dict):
        return {key: clean_value(val) for key, val in value.items()}

    if isinstance(value, list):
        return [clean_value(val) for val in value]

    return value


spark = (
    SparkSession.builder
    .appName("MaritimeAnalyticsMongoDBTransfer")
    .master("local[*]")
    .getOrCreate()
)

client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
client.admin.command("ping")

db = client[DATABASE_NAME]

try:
    for dataset in DATASETS:
        print("\nProcessing:", dataset)

        parquet_path = ANALYTICS_PATH + "\\" + dataset

        dataframe = spark.read.parquet(parquet_path)

        collection = db[dataset]

        collection.delete_many({})

        total_records = dataframe.count()
        batch = []
        inserted = 0

        for row in dataframe.toLocalIterator():
            document = clean_value(row.asDict(recursive=True))
            batch.append(document)

            if len(batch) >= BATCH_SIZE:
                collection.insert_many(batch, ordered=False)
                inserted += len(batch)
                batch = []

        if batch:
            collection.insert_many(batch, ordered=False)
            inserted += len(batch)

        print("Expected records:", total_records)
        print("Inserted records:", inserted)

        if inserted != total_records:
            raise RuntimeError(
                "Record count mismatch in " + dataset
            )

        print("TRANSFER SUCCESSFUL:", dataset)

    print("\nALL ANALYTICS DATASETS TRANSFERRED SUCCESSFULLY!")

finally:
    client.close()
    spark.stop()
